import json,os,subprocess,sys,tempfile,time,unittest
from argparse import Namespace
from pathlib import Path
from unittest.mock import patch
sys.path.insert(0,str(Path(__file__).parent))
import labflow
CLI=str(Path(labflow.__file__))
class QueueTests(unittest.TestCase):
 def test_paused_service_requires_exact_project_command_and_router_recovery(self):
  with tempfile.TemporaryDirectory() as t:
   root=Path(t); (root/'disabled').touch()
   project=str(root/'maya');cmd=['/usr/bin/true']
   (root/'paused-entrypoints.json').write_text(json.dumps([{'project':project,'command':cmd}]))
   args=dict(project=project,command=cmd,no_router=False,keep_router=False,freeze_script=None,priority=0,objective='service')
   with patch.object(labflow,'ROOT',root),patch.object(labflow,'snapshot',return_value={'running':False}),patch.object(labflow,'restore') as restore:
    for change in ({'project':str(root/'other')},{'command':cmd+['extra']},{'no_router':True},{'keep_router':True},{'freeze_script':'other.py'}):
     with self.assertRaisesRegex(RuntimeError,'disabled'):labflow.run(Namespace(**{**args,**change}))
    self.assertEqual(labflow.run(Namespace(**args)),0)
    restore.assert_called_once();self.assertTrue((root/'disabled').is_file())
 def test_serialization_and_failure_release(self):
  with tempfile.TemporaryDirectory() as t:
   root=Path(t);env=dict(os.environ,LABFLOW_STATE=str(root/'state')); log=root/'events'
   def job(n,fail=False):
    code=f"import time;from pathlib import Path;p=Path({str(log)!r});f=p.open('a');f.write('{n} start\\n');f.flush();time.sleep(.4);f.write('{n} end\\n');f.close();raise SystemExit({int(fail)})"
    return subprocess.Popen([sys.executable,CLI,'run','--project',str(root/n),'--no-router','--',sys.executable,'-c',code],env=env,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
   a=job('a',True);time.sleep(.15);b=job('b')
   self.assertEqual(a.wait(timeout=10),1);self.assertEqual(b.wait(timeout=10),0)
   self.assertEqual(log.read_text().splitlines(),['a start','a end','b start','b end'])
   self.assertEqual(json.loads((root/'b/.labflow/status.json').read_text())['state'],'completed')
 def test_recovery_blocks_start(self):
  with tempfile.TemporaryDirectory() as t:
   root=Path(t);state=root/'state';state.mkdir();(state/'recovery.json').write_text('{}')
   result=subprocess.run([sys.executable,CLI,'run','--project',str(root/'p'),'--no-router','--',sys.executable,'-c',"raise Exception('must not run')"],env=dict(os.environ,LABFLOW_STATE=str(state)),capture_output=True,text=True)
   self.assertEqual(result.returncode,labflow.EX_TEMPFAIL);self.assertIn('blocked',result.stderr)
 def test_alive_checks_pid_starttime(self):
  pid=os.getpid(); start=labflow.pid_starttime(pid)
  self.assertIsNotNone(start)
  self.assertTrue(labflow.alive(pid,start))
  self.assertFalse(labflow.alive(pid,start+1))
 def test_db_enables_wal(self):
  with tempfile.TemporaryDirectory() as t:
   with patch.object(labflow,'ROOT',Path(t)):
    c=labflow.db()
    try:self.assertEqual(c.execute('PRAGMA journal_mode').fetchone()[0].lower(),'wal')
    finally:c.close()
 def test_multi_gpu_runs_independently_and_sets_visible_devices(self):
  with tempfile.TemporaryDirectory() as t:
   root=Path(t);env=dict(os.environ,LABFLOW_STATE=str(root/'state'))
   out0=root/'g0.txt';out1=root/'g1.txt'
   code="import os,sys,time;from pathlib import Path;Path(sys.argv[1]).write_text(os.environ.get('ROCR_VISIBLE_DEVICES','')+'\\n'+os.environ.get('LABFLOW_GPU',''));time.sleep(.3)"
   p0=subprocess.Popen([sys.executable,CLI,'run','--project',str(root/'p0'),'--gpu','0','--no-router','--',sys.executable,'-c',code,str(out0)],env=env,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
   p1=subprocess.Popen([sys.executable,CLI,'run','--project',str(root/'p1'),'--gpu','1','--no-router','--',sys.executable,'-c',code,str(out1)],env=env,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
   self.assertEqual(p0.wait(timeout=10),0);self.assertEqual(p1.wait(timeout=10),0)
   self.assertEqual(out0.read_text().splitlines(),['0','0'])
   self.assertEqual(out1.read_text().splitlines(),['1','1'])
 def test_doctor_and_queue_table(self):
  with tempfile.TemporaryDirectory() as t:
   root=Path(t);env=dict(os.environ,LABFLOW_STATE=str(root/'state'),LABFLOW_CONFIG=str(root/'missing.toml'))
   doc=subprocess.run([sys.executable,CLI,'doctor'],env=env,capture_output=True,text=True)
   self.assertEqual(doc.returncode,0);self.assertIn('Router mode:   disabled',doc.stdout)
   q=subprocess.run([sys.executable,CLI,'queue'],env=env,capture_output=True,text=True)
   self.assertEqual(q.returncode,0);self.assertIn('No jobs in queue.',q.stdout)
   self.assertEqual(subprocess.run([sys.executable,CLI,'pause'],env=env,capture_output=True).returncode,0)
   self.assertTrue((root/'state/disabled').exists())
   self.assertEqual(subprocess.run([sys.executable,CLI,'resume'],env=env,capture_output=True).returncode,0)
   self.assertFalse((root/'state/disabled').exists())
 def test_benchmark_recovery_signals_only_new_job_containers(self):
  label='a'*32
  with patch('labflow.subprocess.check_output',return_value='old\nnew\n') as listing:
   with patch('labflow.subprocess.run') as docker:
    docker.return_value.returncode=0
    labflow.drain_benchmark_containers(label,{'containers':['old']})
  self.assertIn('label=autobench.labflow-job='+label,listing.call_args.args[0])
  self.assertEqual([c.args[0] for c in docker.call_args_list],
                   [['docker','kill','--signal=TERM','new'],['docker','wait','new']])
 def test_cancel_kills_child_and_releases(self):
  with tempfile.TemporaryDirectory() as t:
   root=Path(t);env=dict(os.environ,LABFLOW_STATE=str(root/'state'))
   p=subprocess.Popen([sys.executable,CLI,'run','--project',str(root/'p'),'--no-router','--',sys.executable,'-c','import time;time.sleep(30)'],env=env,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
   deadline=time.monotonic()+5
   while not (root/'state/owner.json').exists() and time.monotonic()<deadline:time.sleep(.05)
   p.terminate();self.assertEqual(p.wait(timeout=5),130)
   self.assertFalse((root/'state/owner.json').exists())
if __name__=='__main__':unittest.main()

class ExperimentTests(unittest.TestCase):
 def test_contract_rejects_drift(self):
  from experiment import freeze
  with tempfile.TemporaryDirectory() as t:
   p=Path(t);source=p/'prompt.txt';source.write_text('first')
   a=freeze(p,{'seed':42},[source]);self.assertEqual(a,freeze(p,{'seed':42},[source]))
   source.write_text('changed')
   with self.assertRaisesRegex(RuntimeError,'changed'):freeze(p,{'seed':42},[source])
 def test_trial_requires_all_models_and_validation(self):
  from experiment import trial_gate
  with tempfile.TemporaryDirectory() as t:
   p=Path(t);(p/'asset.glb').write_bytes(b'glTF');(p/'preview.png').write_bytes(b'png')
   report=p/'report.json';report.write_text(json.dumps({'triangles':12,'validator':{'numErrors':0}}))
   case={'model':'a','asset':'001','glb':p/'asset.glb','preview':p/'preview.png','report':report}
   trial_gate(p,[case])
   with self.assertRaisesRegex(RuntimeError,'blocked'):trial_gate(p,[case,{**case,'model':'b','glb':p/'missing.glb'}])
   report.write_text(json.dumps({'triangles':12,'validator':{'numErrors':1}}))
   with self.assertRaises(RuntimeError):trial_gate(p,[case])

class PromotionTests(unittest.TestCase):
 def test_gain_and_quality_required(self):
  from promotion import decide
  base={'decode':30,'usable_per_hour':20,'ttft':1}
  good={'decode':33,'usable_per_hour':22,'ttft':1.02,'gpu_free_mib':512,'host_free_mib':4096,'evidence_complete':True,'regressed_ids':[]}
  self.assertTrue(decide(base,good)['eligible_for_full'])
  for changes in ({'regressed_ids':['Python/x']},{'evidence_complete':False},{'gpu_free_mib':100},{'ttft':1.2},{'decode':30,'usable_per_hour':20}):
   self.assertFalse(decide(base,{**good,**changes})['eligible_for_full'])
