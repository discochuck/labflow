#!/usr/bin/env python3
"""Shared, local GPU job queue. Standard library only."""
import argparse, contextlib, datetime, fcntl, hashlib, json, os
from pathlib import Path
import signal, sqlite3, subprocess, sys, time, tomllib, uuid, urllib.request
ROOT = Path(os.environ.get('LABFLOW_STATE', str(Path.home()/'.local/state/labflow')))
EX_TEMPFAIL = 75
class TempFailError(RuntimeError): pass
def load_config():
    cfg_path = Path(os.environ.get('LABFLOW_CONFIG', str(Path.home()/'.config/labflow/config.toml'))).expanduser()
    defaults = {
        'router_enabled': False,
        'router_container': '',
        'router_url': 'http://127.0.0.1:8080',
        'compose_cmd': [],
        'compose_env': {},
        'temporary_containers': [],
        'models_dir': os.environ.get('LABFLOW_MODELS_DIR', ''),
        'pre_job_cmd': [],
        'post_job_cmd': [],
    }
    if cfg_path.is_file():
        try: defaults.update(tomllib.loads(cfg_path.read_text()))
        except (OSError, ValueError): pass
    return defaults
def now(): return datetime.datetime.now(datetime.timezone.utc).isoformat()
def atomic(path, value):
    path=Path(path); path.parent.mkdir(parents=True,exist_ok=True)
    temp=path.with_name(path.name+'.'+uuid.uuid4().hex+'.tmp')
    temp.write_text(json.dumps(value,indent=2)+'\n'); temp.replace(path)
def gpu_key(gpu=None):
    val=(gpu if gpu is not None else os.environ.get('LABFLOW_GPU','')).strip()
    return val or 'default'
def gpu_file(name, gpu=None):
    key=gpu_key(gpu)
    if key=='default': return ROOT/name
    safe=''.join(c if c.isalnum() or c in ('-','_',',') else '_' for c in key)
    path=ROOT/f'gpu-{safe}'/name
    path.parent.mkdir(parents=True,exist_ok=True)
    return path
def db():
    ROOT.mkdir(parents=True,exist_ok=True)
    c=sqlite3.connect(ROOT/'queue.sqlite',timeout=30); c.row_factory=sqlite3.Row
    c.execute('PRAGMA journal_mode=WAL')
    c.execute('CREATE TABLE IF NOT EXISTS jobs (id TEXT PRIMARY KEY,pid INTEGER,project TEXT,priority INTEGER,created REAL,state TEXT,command TEXT,finished TEXT,exit_code INTEGER,gpu TEXT DEFAULT \'default\')')
    cols={r['name'] for r in c.execute('PRAGMA table_info(jobs)').fetchall()}
    if 'gpu' not in cols: c.execute("ALTER TABLE jobs ADD COLUMN gpu TEXT DEFAULT 'default'")
    c.commit(); return c
def pid_starttime(pid):
    try:
        stat=Path(f'/proc/{pid}/stat').read_text()
        return int(stat[stat.rfind(')')+2:].split()[19])
    except (OSError,ValueError,IndexError): return None
def alive(pid, starttime=None):
    try: os.kill(pid,0)
    except ProcessLookupError: return False
    except PermissionError: pass
    if starttime is not None:
        current=pid_starttime(pid)
        if current is not None and current!=starttime: return False
    return True
def api(path,payload=None):
    base=load_config().get('router_url','http://127.0.0.1:8080').rstrip('/')
    req=urllib.request.Request(base+path,data=None if payload is None else json.dumps(payload).encode(),headers={'Content-Type':'application/json'})
    with urllib.request.urlopen(req,timeout=10) as r:return json.load(r)
def snapshot():
    cfg=load_config()
    router=cfg.get('router_container','')
    if not cfg.get('router_enabled') or not router:
        return {'container':'','running':False,'command':[],'image':'','containers':[],'loaded':[]}
    p=subprocess.run(['docker','inspect',router],capture_output=True,text=True,timeout=15)
    if p.returncode:raise RuntimeError('Cannot snapshot the normal router: '+p.stderr)
    d=json.loads(p.stdout)[0]
    models=api('/models')['data'] if d['State']['Running'] else []
    if models:
        from urllib.parse import urlencode
        deadline=time.monotonic()+3600
        while any(any(slot.get('is_processing') for slot in api('/slots?'+urlencode({'model':m['id'],'autoload':'false'}))) for m in models if m.get('status',{}).get('value')=='loaded'):
            if time.monotonic()>deadline:raise RuntimeError('Normal router remained busy for one hour; job did not interrupt it')
            time.sleep(2)
        models=api('/models')['data']
    return {'container':router,'running':d['State']['Running'],'command':d['Config']['Cmd'],'image':d['Image'],'containers':subprocess.check_output(['docker','ps','--format','{{.Names}}'],text=True).splitlines(),'loaded':[m['id'] for m in models if m.get('status',{}).get('value') in ('loaded','loading')]}
def drain_benchmark_containers(job_id, snapshot):
    """Drain containers created under this reservation while the GPU lock is held."""
    if not job_id or not all(c in '0123456789abcdef' for c in job_id) or len(job_id) != 32:
        raise ValueError('Invalid benchmark job label')
    containers = subprocess.check_output(
        ['docker', 'ps', '--filter', f'label=autobench.labflow-job={job_id}',
         '--format', '{{.Names}}'], text=True, timeout=15,
    ).splitlines()
    preexisting = set(snapshot.get('containers', []))
    for name in set(containers) - preexisting:
        # Signal the container init; wait for an orderly exit without a forced stop.
        result = subprocess.run(['docker', 'kill', '--signal=TERM', name], capture_output=True, timeout=15)
        if result.returncode:
            active = subprocess.check_output(
                ['docker', 'ps', '--filter', f'label=autobench.labflow-job={job_id}',
                 '--format', '{{.Names}}'], text=True, timeout=15,
            ).splitlines()
            if name in active:
                raise RuntimeError(f'Cannot signal benchmark container {name}')
            continue
        try:
            subprocess.run(['docker', 'wait', name], capture_output=True, check=True, timeout=45)
        except subprocess.CalledProcessError:
            # An auto-removed container can disappear between delivery and docker wait.
            active = subprocess.check_output(
                ['docker', 'ps', '--filter', f'label=autobench.labflow-job={job_id}',
                 '--format', '{{.Names}}'], text=True, timeout=15,
            ).splitlines()
            if name in active:
                raise
        except subprocess.TimeoutExpired as error:
            raise RuntimeError(f'Benchmark container {name} has not drained; recovery is still required') from error

def restore(s):
    cfg=load_config()
    temporary=set(cfg.get('temporary_containers',[]))
    for name in temporary-set(s.get('containers',[])):
        subprocess.run(['docker','rm','-f',name],capture_output=True,timeout=30)
    router=s.get('container') or cfg.get('router_container','')
    if not s.get('running') or not router:return
    current=subprocess.run(['docker','inspect',router],capture_output=True,text=True,check=True,timeout=15)
    info=json.loads(current.stdout)[0]
    if info['Config']['Cmd']!=s['command'] and cfg.get('compose_cmd'):
        override=ROOT/'restore-compose.json'
        atomic(override,{'services':{'server':{'command':s['command']}}})
        env=dict(os.environ,**{str(k):str(v) for k,v in cfg.get('compose_env',{}).items()})
        subprocess.run([*cfg['compose_cmd'],'-f',str(override),'up','-d','--wait','--wait-timeout','240'],env=env,check=True,timeout=270)
    subprocess.run(['docker','start',router],capture_output=True,check=True,timeout=30)
    deadline=time.monotonic()+300
    for alias in s['loaded']:
        while True:
            try:
                models=api('/models')['data']; item=next(m for m in models if m['id']==alias)
                if item.get('status',{}).get('value') not in ('loaded','loading'):api('/models/load',{'model':alias})
                from urllib.parse import urlencode
                if api('/props?'+urlencode({'model':alias,'autoload':'false'})).get('model_alias')==alias:break
            except Exception:
                if time.monotonic()>deadline:raise RuntimeError('Router restoration timed out: '+alias)
            if time.monotonic()>deadline:raise RuntimeError('Router restoration timed out: '+alias)
            time.sleep(1)
    if api('/health').get('status')!='ok':raise RuntimeError('Restored router is unhealthy')
def project_status(project, **changes):
    path=Path(project)/'.labflow/status.json'
    previous=json.loads(path.read_text()) if path.exists() else {}
    value={**previous,**changes,'updated_at':now()}; atomic(path,value)
    text='# Project status\n\n'+'\n'.join(f'- **{k.replace("_"," ")}:** {v}' for k,v in value.items())+'\n'
    temp=path.parent/f'STATUS.{uuid.uuid4().hex}.tmp.md';temp.write_text(text);temp.replace(path.parent/'STATUS.md')
    return value

def run(args):
    cmd=args.command[1:] if args.command[:1]==['--'] else args.command
    if not cmd:raise ValueError('A command is required')
    if (ROOT/'disabled').exists():
        allow=ROOT/'paused-entrypoints.json'
        entry={'project':str(Path(args.project).resolve()),'command':cmd}
        approved=json.loads(allow.read_text()) if allow.is_file() else []
        if entry not in approved or args.no_router or args.keep_router or args.freeze_script:
            raise RuntimeError('Labflow job execution is disabled')
    gpu=gpu_key(getattr(args,'gpu',None))
    owner_path=gpu_file('owner.json',gpu); recovery_path=gpu_file('recovery.json',gpu); lock_path=gpu_file('gpu.lock',gpu)
    if os.environ.get('LABFLOW_JOB') and owner_path.exists():
        owner=json.loads(owner_path.read_text())
        if owner['job_id']==os.environ['LABFLOW_JOB'] and alive(owner['pid'], owner.get('starttime')):
            return subprocess.call(cmd)
    if not args.freeze_script and len(cmd)>1 and Path(cmd[1]).suffix=='.py' and Path(cmd[1]).is_file():args.freeze_script=cmd[1]
    project=str(Path(args.project).resolve()); ident=uuid.uuid4().hex; c=db()
    c.execute('INSERT INTO jobs (id,pid,project,priority,created,state,command,finished,exit_code,gpu) VALUES (?,?,?,?,?,?,?,?,?,?)',(ident,os.getpid(),project,args.priority,time.time(),'queued',json.dumps(cmd),None,None,gpu));c.commit()
    previous_path=Path(project)/'.labflow/status.json'
    previous=json.loads(previous_path.read_text()) if previous_path.exists() else {}
    project_status(project,state='queued',job_id=ident,objective=args.objective or previous.get('objective') or 'Run '+Path(cmd[-1]).name,command=cmd,next_action='Wait for shared GPU reservation')
    child=None; snap=None; acquired=False; code=1
    def stop(*_): raise KeyboardInterrupt()
    old={s:signal.signal(s,stop) for s in (signal.SIGTERM,signal.SIGINT)}
    lock=lock_path.open('a')
    try:
        print('LABFLOW queued',ident,project,flush=True)
        while not acquired:
            if recovery_path.exists():raise TempFailError('GPU queue blocked by recovery.json; run labflow recover')
            for row in c.execute("SELECT id,pid FROM jobs WHERE state IN ('queued','running') AND COALESCE(gpu,'default')=?",(gpu,)).fetchall():
                if not alive(row['pid']):c.execute("UPDATE jobs SET state='abandoned',finished=? WHERE id=?",(now(),row['id']))
            c.commit()
            try:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
            except BlockingIOError:time.sleep(.25);continue
            head=c.execute("SELECT id FROM jobs WHERE state='queued' AND COALESCE(gpu,'default')=? ORDER BY priority DESC,created,id LIMIT 1",(gpu,)).fetchone()
            if head and head['id']==ident:acquired=True
            else:fcntl.flock(lock,fcntl.LOCK_UN);time.sleep(.25)
        if recovery_path.exists():raise TempFailError('Recovery required before starting')
        c.execute("UPDATE jobs SET state='running' WHERE id=?",(ident,));c.commit()
        if not args.no_router:
            snap=snapshot();atomic(recovery_path,{'job_id':ident,'gpu':gpu,'snapshot':snap,'at':now()})
            pre_cmd=load_config().get('pre_job_cmd') or []
            if pre_cmd:
                subprocess.run(pre_cmd,env=dict(os.environ,LABFLOW_JOB=ident,LABFLOW_GPU=gpu),check=True,timeout=120)
        if args.freeze_script and Path(args.freeze_script).name not in ('router_ctl.py','promote-router.py','activate.py','rerun.py','manage.py','client.py'):
            from experiment import freeze_entry,preflight
            freeze_entry(args.freeze_script, runtime=snap, arguments=cmd[2:])
            preflight(Path(args.freeze_script).parent)
        atomic(owner_path,{'job_id':ident,'gpu':gpu,'pid':os.getpid(),'starttime':pid_starttime(os.getpid()),'project':project})
        project_status(project,state='running',next_action='Complete job and restore router',artifacts=project)
        env=dict(os.environ,LABFLOW_JOB=ident,LABFLOW_OWNER_PID=str(os.getpid()),LABFLOW_GPU=gpu)
        if gpu!='default' and all(part.isdigit() for part in gpu.split(',')):
            env.setdefault('ROCR_VISIBLE_DEVICES',gpu);env.setdefault('HIP_VISIBLE_DEVICES',gpu);env.setdefault('CUDA_VISIBLE_DEVICES',gpu)
        if args.freeze_script:env['LABFLOW_EXPERIMENT_ACTIVE']='1'
        child=subprocess.Popen(cmd,env=env,start_new_session=True)
        if snap:atomic(recovery_path,{'job_id':ident,'gpu':gpu,'snapshot':snap,'child_pid':child.pid,'child_starttime':pid_starttime(child.pid),'at':now()})
        while True:
            try:code=child.wait(timeout=5);break
            except subprocess.TimeoutExpired:
                progress=Path(project)/'progress.json'
                if progress.exists():
                    try:project_status(project,progress=json.loads(progress.read_text()),next_action='Continue current stage; inspect progress for review gates')
                    except (ValueError,OSError):pass
    except KeyboardInterrupt:
        code=130
        if child and child.poll() is None:
            os.killpg(child.pid,signal.SIGTERM)
            try:child.wait(timeout=30)
            except subprocess.TimeoutExpired:os.killpg(child.pid,signal.SIGKILL);child.wait()
    finally:
        error=None
        if snap:
            try:
                if code==0 and args.keep_router:snap=snapshot()
                if code != 0:drain_benchmark_containers(ident, snap)
                restore(snap);recovery_path.unlink(missing_ok=True)
            except Exception as exc:error=str(exc);code=1
            post_cmd=load_config().get('post_job_cmd') or []
            if post_cmd:
                try: subprocess.run(post_cmd,env=dict(os.environ,LABFLOW_JOB=ident,LABFLOW_GPU=gpu,LABFLOW_EXIT_CODE=str(code)),check=False,timeout=120)
                except Exception as exc: error=error or str(exc)
        if acquired:owner_path.unlink(missing_ok=True)
        state='recovery_required' if error else 'completed' if code==0 else 'failed'
        c.execute('UPDATE jobs SET state=?,finished=?,exit_code=? WHERE id=?',(state,now(),code,ident));c.commit()
        progress_path=Path(project)/'progress.json'
        progress={}
        if progress_path.exists():
            try:progress=json.loads(progress_path.read_text())
            except (ValueError,OSError):pass
        review=progress.get('state',progress.get('stage')) in ('awaiting_review','awaiting_visual_comparison','awaiting_visual_review')
        project_status(project,state='awaiting_review' if code==0 and review else state,exit_code=code,restoration_error=error,progress=progress,next_action='Run labflow recover' if error else 'Review outputs; approve the review file and rerun to resume' if review else 'Review saved results')
        lock.close();c.close()
        for s,h in old.items():signal.signal(s,h)
    return code

def guarded_entry():
    """Wrap direct script launches; nested children inherit the reservation."""
    owner=ROOT/'owner.json'
    if os.environ.get('LABFLOW_JOB') and owner.exists():
        d=json.loads(owner.read_text())
        if d['job_id']==os.environ['LABFLOW_JOB'] and alive(d['pid'], d.get('starttime')):
            if not os.environ.get('LABFLOW_EXPERIMENT_ACTIVE') and Path(sys.argv[0]).name not in ('router_ctl.py','promote-router.py','activate.py','rerun.py','manage.py','client.py'):
                from experiment import freeze_entry,preflight
                recovery=ROOT/'recovery.json';runtime=json.loads(recovery.read_text())['snapshot'] if recovery.exists() else None
                freeze_entry(sys.argv[0],runtime=runtime,arguments=sys.argv[1:]);preflight(Path(sys.argv[0]).resolve().parent)
                os.environ['LABFLOW_EXPERIMENT_ACTIVE']='1'
            return
    if any(a in ('--help','-h') for a in sys.argv[1:]):return
    if len(sys.argv)>1 and (sys.argv[1]=='status' or (Path(sys.argv[0]).name=='manage.py' and 'status' in sys.argv[1:])):return
    if Path(sys.argv[0]).name=='lab.py' and len(sys.argv)>1 and sys.argv[1]=='start':
        raise SystemExit('Standalone start cannot retain a GPU reservation. Use labflow run --project <dir> -- <session command> for a complete start/work/stop session.')
    script=Path(sys.argv[0]).name
    keep=script in ('router_ctl.py','promote-router.py','activate.py') or (script=='manage.py' and any(a in ('start','previous','restore') for a in sys.argv[1:]))
    extra=['--keep-router'] if keep else []
    os.execv(sys.executable,[sys.executable,str(Path(__file__).resolve()),'run','--project',str(Path(sys.argv[0]).resolve().parent),'--freeze-script',str(Path(sys.argv[0]).resolve()),*extra,'--',sys.executable,*sys.argv])

def main():
    p=argparse.ArgumentParser(); sub=p.add_subparsers(dest='action',required=True)
    r=sub.add_parser('run');r.add_argument('--project',required=True);r.add_argument('--priority',type=int,default=0);r.add_argument('--gpu',default=None,help='GPU slot/index (default: single shared GPU)');r.add_argument('--objective');r.add_argument('--freeze-script');r.add_argument('--keep-router',action='store_true',help='Preserve successful intentional model/configuration changes');r.add_argument('--no-router',action='store_true',help='CPU-only queue tests; do not use for GPU jobs');r.add_argument('command',nargs=argparse.REMAINDER)
    q=sub.add_parser('queue');q.add_argument('--json',action='store_true',help='Output raw JSON');q.add_argument('--limit',type=int,default=30)
    w=sub.add_parser('watch',help='Live-refreshing queue view');w.add_argument('--interval',type=float,default=2.0);w.add_argument('--limit',type=int,default=15)
    sub.add_parser('pause',help='Pause new GPU job admission')
    sub.add_parser('resume',help='Resume GPU job admission')
    rec=sub.add_parser('recover');rec.add_argument('--gpu',default=None,help='GPU slot/index to recover')
    can=sub.add_parser('cancel');can.add_argument('job_id',help='Job ID or unique prefix')
    sub.add_parser('doctor',help='Check Labflow state, locks, config, and Docker')
    sub.add_parser('projects')
    edit=sub.add_parser('set-status');edit.add_argument('project');edit.add_argument('--objective');edit.add_argument('--next-action');edit.add_argument('--latest-validated-result')
    s=sub.add_parser('status');s.add_argument('project')
    a=p.parse_args()
    if a.action=='run':return run(a)
    if a.action=='queue':
        c=db();rows=[dict(r) for r in c.execute('SELECT * FROM jobs ORDER BY created DESC LIMIT ?',(a.limit,))];c.close()
        if a.json:print(json.dumps(rows,indent=2))
        elif not rows:print('No jobs in queue.')
        else:
            print(f"{'ID':10s}  {'STATE':12s}  {'GPU':8s}  {'PRI':>3s}  {'EXIT':>4s}  PROJECT")
            print('-'*76)
            for r in rows:
                ex='-' if r['exit_code'] is None else str(r['exit_code'])
                print(f"{r['id'][:10]:10s}  {r['state']:12s}  {(r.get('gpu') or 'default'):8s}  {r['priority']:>3d}  {ex:>4s}  {r['project']}")
    if a.action=='pause':
        ROOT.mkdir(parents=True,exist_ok=True);(ROOT/'disabled').touch();print('Labflow paused (disabled marker created).')
    if a.action=='resume':
        (ROOT/'disabled').unlink(missing_ok=True);print('Labflow resumed.')
    if a.action=='watch':
        try:
            while True:
                c=db();rows=[dict(r) for r in c.execute('SELECT * FROM jobs ORDER BY created DESC LIMIT ?',(a.limit,))];c.close()
                sys.stdout.write('\033[2J\033[H')
                print(f'Labflow watch ({now()[:19]}Z) | paused={(ROOT/"disabled").exists()} | recovery={(ROOT/"recovery.json").exists()}\n')
                if not rows:print('No jobs in queue.')
                else:
                    print(f"{'ID':10s}  {'STATE':12s}  {'GPU':8s}  {'PRI':>3s}  {'EXIT':>4s}  PROJECT")
                    print('-'*76)
                    for r in rows:
                        ex='-' if r['exit_code'] is None else str(r['exit_code'])
                        print(f"{r['id'][:10]:10s}  {r['state']:12s}  {(r.get('gpu') or 'default'):8s}  {r['priority']:>3d}  {ex:>4s}  {r['project']}")
                sys.stdout.flush();time.sleep(max(0.2,a.interval))
        except KeyboardInterrupt:return 0
    if a.action=='cancel':
        c=db()
        matches=[dict(r) for r in c.execute("SELECT * FROM jobs WHERE id LIKE ? AND state IN ('queued','running')",(a.job_id+'%',)).fetchall()]
        if not matches:c.close();raise RuntimeError('No active job matches '+a.job_id)
        if len(matches)>1:c.close();raise RuntimeError('Ambiguous job prefix '+a.job_id)
        row=matches[0]
        if row['pid'] and alive(row['pid']):
            try:os.kill(row['pid'],signal.SIGTERM)
            except OSError:pass
        c.execute("UPDATE jobs SET state='cancelled',finished=? WHERE id=?",(now(),row['id']));c.commit();c.close()
        print('Cancelled',row['id'][:10])
    if a.action=='doctor':
        cfg=load_config()
        print(f'State dir:     {ROOT} (exists={ROOT.is_dir()})')
        print(f'Disabled:      {(ROOT/"disabled").exists()}')
        print(f'Recovery lock: {(ROOT/"recovery.json").exists()}')
        print(f'Active owner:  {(ROOT/"owner.json").exists()}')
        print(f'Router mode:   {"enabled ("+cfg["router_container"]+")" if cfg.get("router_enabled") else "disabled"}')
        dk=subprocess.run(['docker','info'],capture_output=True,text=True,timeout=10)
        print(f'Docker:        {"ok" if dk.returncode==0 else "unavailable"}')
        return 0
    if a.action=='status':print((Path(a.project)/'.labflow/status.json').read_text())
    if a.action=='set-status':project_status(a.project,**{k:v for k,v in vars(a).items() if k not in ('action','project') and v is not None})
    if a.action=='projects':
        index=json.loads((ROOT/'projects.json').read_text())
        print(json.dumps([json.loads((Path(p)/'.labflow/status.json').read_text()) for p in index['projects']],indent=2))
    if a.action=='recover':
        ROOT.mkdir(parents=True,exist_ok=True)
        gpu=gpu_key(a.gpu)
        with gpu_file('gpu.lock',gpu).open('a') as f:
            fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)
            path=gpu_file('recovery.json',gpu)
            if path.exists():
                recovery=json.loads(path.read_text());pid=recovery.get('child_pid');start=recovery.get('child_starttime')
                if pid and alive(pid, start):
                    os.killpg(pid,signal.SIGTERM)
                    deadline=time.monotonic()+30
                    while alive(pid, start) and time.monotonic()<deadline:time.sleep(.1)
                    if alive(pid, start):os.killpg(pid,signal.SIGKILL)
                drain_benchmark_containers(recovery['job_id'], recovery['snapshot'])
                restore(recovery['snapshot'])
                path.unlink()
            print('Recovery complete')
    return 0
if __name__=='__main__':
    try:sys.exit(main())
    except TempFailError as exc:print('labflow:',exc,file=sys.stderr);sys.exit(EX_TEMPFAIL)
    except Exception as exc:print('labflow:',exc,file=sys.stderr);sys.exit(1)
