"""Immutable experiment contracts, attributed attempts, and trial gates."""
import hashlib,json,os,time
from pathlib import Path
from labflow import atomic,now,project_status

def digest(path):return hashlib.sha256(Path(path).read_bytes()).hexdigest()
def freeze(project,settings=None,inputs=()):
 project=Path(project); files={str(Path(p).resolve()):digest(p) for p in inputs if Path(p).is_file()}
 contract={'schema':1,'settings':settings or {},'input_sha256':files}
 ident=hashlib.sha256(json.dumps(contract,sort_keys=True,separators=(',',':')).encode()).hexdigest()
 path=project/'.labflow/experiment.json'
 if path.exists():
  old=json.loads(path.read_text())
  if old['id']!=ident:raise RuntimeError('Experiment settings or source changed. Preserve existing outputs and choose a new experiment directory; do not mix results. Contract: '+str(path))
 else:atomic(path,{'id':ident,'created_at':now(),**contract})
 project_status(project,experiment_id=ident,configuration=str(path))
 return ident

def weights_file_identity():
    from labflow import load_config
    models_dir = load_config().get('models_dir', '')
    if not models_dir:
        return {}
    base = Path(models_dir).expanduser()
    if not base.is_dir():
        return {}
    result = {}
    for file in base.glob('*.gguf'):
        current = file.stat()
        result[file.name] = {'bytes': current.st_size, 'mtime_ns': current.st_mtime_ns}
    return result

def freeze_entry(script, runtime=None, arguments=None):
 p=Path(script).resolve();project=p.parent
 # Include imported harnesses, prompts, model/runtime selection, and frozen suites.
 inputs=[p,*project.glob('*.txt'),*project.glob('*.cjs'),*project.glob('*.py')]
 inputs += [project/n for n in ('roster.json','model.lock.json','models.ini','runtime-router.json')]
 inputs += [project.parent/'model.lock.json']
 weights=weights_file_identity()
 return freeze(project,{'arguments':arguments or [],'weights_file_identity':weights,'runtime_image':(runtime or {}).get('image'),'entrypoint':str(p),'evaluation':'raw attempts retained; infrastructure failures excluded from model score','historical_results':'pre-contract outputs are historical, not certified by this contract'},inputs)

def record_attempt(project,model,asset,outcome,error=None,elapsed_seconds=None,artifacts=None):
 if outcome not in ('passed','model_failure','infrastructure_failure'):raise ValueError(outcome)
 project=Path(project);contract=json.loads((project/'.labflow/experiment.json').read_text())
 row={'at':now(),'experiment_id':contract['id'],'model':model,'asset':asset,'outcome':outcome,'error':error,'elapsed_seconds':elapsed_seconds,'artifacts':artifacts}
 path=project/'.labflow/attempts.jsonl';path.parent.mkdir(exist_ok=True)
 with path.open('a') as f:f.write(json.dumps(row)+'\n')
 return row

def trial_gate(project,cases):
 """cases: model, asset, GLB, preview, report; fail closed on missing evidence."""
 results=[]
 for case in cases:
  errors=[]
  for key in ('glb','preview','report'):
   path=Path(case[key])
   if not path.is_file() or not path.stat().st_size:errors.append('Missing '+key+': '+str(path))
  if not errors:
   report=json.loads(Path(case['report']).read_text());validator=report.get('validator',{'numErrors':report['gltf_errors']} if 'gltf_errors' in report else {})
   if 'numErrors' not in validator:errors.append('Report lacks GLB validator result')
   elif validator['numErrors']!=0:errors.append('GLB validation errors')
   if report.get('triangles',0)<=0:errors.append('Empty geometry')
  results.append({**{k:str(v) for k,v in case.items()},'artifact_sha256':{k:digest(case[k]) for k in ('glb','preview','report') if Path(case[k]).is_file()},'passed':not errors,'errors':errors})
 passed=bool(results) and all(r['passed'] for r in results)
 atomic(Path(project)/'.labflow/trial-gate.json',{'at':now(),'passed':passed,'cases':results})
 if not passed:raise RuntimeError('End-to-end trial gate failed; bulk generation is blocked. See .labflow/trial-gate.json')
 return results


def preflight(project):
 project=Path(project)
 renderer=project/'render.cjs'
 if not renderer.exists():return
 import subprocess
 folder=project/'.labflow/preflight';folder.mkdir(parents=True,exist_ok=True)
 fixture=folder/'fixture.js'
 fixture.write_text("const root=new THREE.Group();root.add(new THREE.Mesh(new THREE.BoxGeometry(.4,.3,.2),new THREE.MeshStandardMaterial({color:0x4477aa})));return root;\n")
 command=['node',str(renderer),str(fixture),str(folder/'render')]
 roster=project/'roster.json'
 if roster.exists():
  asset=json.loads(roster.read_text())[0];atomic(folder/'asset.json',asset);command.append(str(folder/'asset.json'))
 result=subprocess.run(command,capture_output=True,text=True,timeout=180)
 atomic(folder/'result.json',{'at':now(),'returncode':result.returncode,'stdout':result.stdout,'stderr':result.stderr})
 if result.returncode:raise RuntimeError('Infrastructure preflight failed before generation: '+result.stderr[-1500:])
 trial_gate(project,[dict(model='deterministic-harness-fixture',asset='fixture',glb=next((folder/'render').glob('*.glb'),folder/'render/missing.glb'),preview=folder/'render/threequarter.png',report=folder/'render/geometry.json')])
