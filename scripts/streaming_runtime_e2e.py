#!/usr/bin/env python3
"""Streaming before LIST EOF, live limits, directory lists and detached processes."""
import argparse,csv,gzip,hashlib,io,json,os,sqlite3,subprocess,sys,tempfile,threading,time,urllib.error,urllib.parse,urllib.request
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from pathlib import Path
from comparison_e2e import port,stop

def main():
 ap=argparse.ArgumentParser();ap.add_argument('--binary',required=True);args=ap.parse_args();binary=str(Path(args.binary).resolve())
 import boto3
 from botocore.config import Config
 env={k:v for k,v in os.environ.items() if not k.startswith(('RCLONE_','AWS_','RUSTCLONE_READY','RUSTCLONE_PARENT','RUSTCLONE_DAEMON'))};env.update(AK='fixture',SK='fixture',RUSTCLONE_CLUSTER_TOKEN='stream-runtime-fixture-token',RUSTCLONE_RCLONE_BIN='/must-not-run-rclone')
 passed=[];processes=[];servers=[];background=[]
 with tempfile.TemporaryDirectory(prefix='rustclone-stream-runtime-') as tmp,open(Path(tmp)/'services.log','w') as log:
  root=Path(tmp);mp,gp,cp=port(),port(),port();backend=f'http://127.0.0.1:{mp}';endpoint=f'http://127.0.0.1:{gp}';url=f'http://127.0.0.1:{cp}';db=root/'master.db';runtime=root/'runtime.toml'
  state={'list_prefix':None,'list_fail':False,'data_prefix':None,'deny_list':None,'active':set(),'starts':[],'gates':{}};lock=threading.Lock();list_held=threading.Event();list_release=threading.Event();data_all=threading.Event()
  def wait(fn,seconds=30):
   end=time.monotonic()+seconds;last=None
   while time.monotonic()<end:
    try:
     result=fn()
     if result:return result
    except (OSError,urllib.error.URLError) as error:last=error
    time.sleep(.03)
   raise AssertionError(('timeout',last,(root/'services.log').read_text()[-1800:]))
  heads_ready=threading.Event()
  class Relay(BaseHTTPRequestHandler):
   def log_message(self,*a):pass
   def handle_request(self):
    parsed=urllib.parse.urlsplit(self.path);query=urllib.parse.parse_qs(parsed.query,keep_blank_values=True)
    if self.headers.get('Transfer-Encoding','').lower()=='chunked':
     chunks=[]
     while True:
      n=int(self.rfile.readline().split(b';')[0],16)
      if not n:
       while self.rfile.readline().strip():pass
       break
      chunks.append(self.rfile.read(n));assert self.rfile.read(2)==b'\r\n'
     body=b''.join(chunks)
    else:body=self.rfile.read(int(self.headers.get('Content-Length','0')))
    is_list=self.command=='GET' and parsed.path in ['/source-bucket','/target-bucket','/inventory-bucket'];key=urllib.parse.unquote(parsed.path.removeprefix('/source-bucket/'))
    if self.command=='HEAD' and parsed.path.endswith('/read-only.checksum'):
     self.send_response(403);self.send_header('Content-Length','0');self.end_headers();return
    if self.command=='HEAD' and key.startswith('ordered/'):
     with lock:
      state['head_count']+=1
      state['head_peak']=max(state['head_peak'],state['head_count'])
      if state['head_count']>=2:heads_ready.set()
     if key.endswith('/000'):heads_ready.wait(3);time.sleep(.1)
     with lock:state['head_count']-=1
    if is_list:
     if parsed.path=='/target-bucket' and state.get('deny_target_list'):
      self.send_response(403);self.send_header('Content-Length','0');self.end_headers();return
     if parsed.path=='/inventory-bucket' and state.get('deny_inventory_list'):
      self.send_response(403);self.send_header('Content-Length','0');self.end_headers();return
     if parsed.path=='/source-bucket' and state['deny_list'] and query.get('prefix',[''])[0].startswith(state['deny_list']):self.send_response(403);self.send_header('Content-Length','0');self.end_headers();return
     query['max-keys']=['2']
     if parsed.path=='/source-bucket' and state['list_prefix'] and query.get('prefix',[''])[0].startswith(state['list_prefix']) and ('continuation-token' in query or 'marker' in query):
      list_held.set();list_release.wait(timeout=45)
      if state['list_fail']:self.send_response(403);self.send_header('Content-Length','0');self.end_headers();return
     path=parsed.path+'?'+urllib.parse.urlencode(query,doseq=True)
    else:path=self.path
    gated=self.command=='GET' and not is_list and parsed.path.startswith('/source-bucket/') and state['data_prefix'] and key.startswith(state['data_prefix'])
    if gated:
     with lock:state['active'].add(key);state['starts'].append(key);gate=state['gates'].setdefault(key,threading.Event())
     while not gate.wait(.05) and not data_all.is_set():pass
    headers={k:v for k,v in self.headers.items() if k.lower() not in ['host','content-length','connection','transfer-encoding']}
    if self.command in ('PUT','POST','PATCH') and not any(k.lower()=='content-type' for k in headers):headers['Content-Type']='application/octet-stream'
    request=urllib.request.Request(backend+path,data=body if self.command in ['PUT','POST','PATCH'] else None,headers=headers,method=self.command)
    try:r=urllib.request.urlopen(request,timeout=30)
    except urllib.error.HTTPError as e:r=e
    data=r.read()
    if gated:
     with lock:state['active'].discard(key)
    self.send_response(r.status)
    for k,v in r.headers.items():
     if k.lower() not in ['server','date','content-length','connection','transfer-encoding']:self.send_header(k,v)
    self.send_header('Content-Length',r.headers.get('Content-Length','0') if self.command=='HEAD' else str(len(data)));self.end_headers()
    if self.command!='HEAD':
     try:self.wfile.write(data)
     except (BrokenPipeError,ConnectionResetError):pass
   do_GET=do_HEAD=do_PUT=do_POST=do_DELETE=do_PATCH=handle_request
  config=root/'storage.toml';config.write_text(''.join(f'[remotes.{name}]\nkind="s3"\nbucket="{bucket}"\nregion="us-east-1"\nendpoint="{endpoint}"\nallow_http=true\naccess_key_env="AK"\nsecret_key_env="SK"\n' for name,bucket in [('src','source-bucket'),('dst','target-bucket'),('inv','inventory-bucket')]))
  def run(*argv,ok=True,configured=True):
   r=subprocess.run([binary,*(['--config',str(config)] if configured else []),*map(str,argv)],env=env,capture_output=True,text=True,timeout=120);assert (r.returncode==0)==ok,(argv,r.returncode,r.stderr,(root/'services.log').read_text()[-2000:]);return r
  def rpc(path,data=None):
   req=urllib.request.Request(url+path,data=json.dumps(data).encode() if data is not None else None,headers={'Content-Type':'application/json','Authorization':'Bearer '+env['RUSTCLONE_CLUSTER_TOKEN']});return json.load(urllib.request.urlopen(req,timeout=10))
  def limits(worker,job,extra=''):
   temp=runtime.with_suffix('.new');temp.write_text(f'[runtime]\nworker_transfers={worker}\njob_transfers={job}\n'+extra);temp.replace(runtime)
  def start_worker(name='node-a',transfers=1):
   p=subprocess.Popen([binary,'--config',str(config),'worker','--coordinator',url,'--worker-id',name,'--transfers',str(transfers)],env=env,stdout=log,stderr=log);processes.append(p);return p
  def seed(prefix,n):
   for i in range(n):s3.put_object(Bucket='source-bucket',Key=f'{prefix}{i:03}',Body=f'data-{i}'.encode())
  def exists(bucket,key):
   try:s3.head_object(Bucket=bucket,Key=key);return True
   except Exception:return False
  def begin(prefix,destination,mode='copy'):
   return json.loads(run('submit','src:'+prefix,'dst:'+destination,'--mode',mode,'--coordinator',url).stdout)['job_id']
  def complete(job):
   status=rpc('/v1/jobs/'+job);assert status['state']!='failed',status;return status if status['state']=='succeeded' else None
  def gate(prefix,failed=False):state.update(list_prefix=prefix,list_fail=failed);list_held.clear();list_release.clear()
  def ungate():state['list_prefix']=None;list_release.set()
  def reset_data(prefix):
   data_all.set();time.sleep(.1)
   with lock:state['active'].clear();state['starts'].clear();state['gates'].clear()
   state['data_prefix']=prefix;data_all.clear()
  def active():
   with lock:return set(state['active'])
  def release_one(key):
   with lock:state['gates'][key].set()
  try:
   moto=subprocess.Popen([sys.executable,'-m','moto.server','-H','127.0.0.1','-p',str(mp)],env=env,stdout=log,stderr=log);processes.append(moto);wait(lambda:urllib.request.urlopen(backend,timeout=.2))
   s3=boto3.client('s3',endpoint_url=backend,region_name='us-east-1',aws_access_key_id='fixture',aws_secret_access_key='fixture',config=Config(retries={'max_attempts':0}))
   for bucket in ['source-bucket','target-bucket','inventory-bucket']:s3.create_bucket(Bucket=bucket)
   relay=ThreadingHTTPServer(('127.0.0.1',gp),Relay);servers.append(relay);threading.Thread(target=relay.serve_forever,daemon=True).start()
   limits(1,1);master=subprocess.Popen([binary,'--config',str(config),'--runtime-config',str(runtime),'master','--listen',f'127.0.0.1:{cp}','--db',str(db),'--lease-seconds','2'],env=env,stdout=log,stderr=log);processes.append(master);wait(lambda:rpc('/v1/capabilities'))
   run('worker','--coordinator',url,'--processes','2','--transfers','0','--daemon','--pid-file',root/'invalid-worker.pid','--log-file',root/'invalid-worker.log',ok=False)
   worker=start_worker();seed('early/',4);gate('early/');job=begin('early/','early/');assert list_held.wait(20)
   wait(lambda:exists('target-bucket','early/000'));assert rpc('/v1/jobs/'+job)['scanning'];ungate();wait(lambda:complete(job))
   passed.append('copy begins before the blocked second LIST page finishes, even with fewer than 128 objects; submit returns a persistent job ID immediately')
   seed('sync/',4);s3.put_object(Bucket='target-bucket',Key='sync/extra',Body=b'extra');gate('sync/');reset_data('sync/003');job=begin('sync/','sync/','sync');assert list_held.wait(20);wait(lambda:exists('target-bucket','sync/000'));assert exists('target-bucket','sync/extra');ungate();wait(lambda:active());wait(lambda:not rpc('/v1/jobs/'+job).get('scanning',False));assert exists('target-bucket','sync/extra');data_all.set();wait(lambda:complete(job));assert not exists('target-bucket','sync/extra');state['data_prefix']=None
   passed.append('sync copies during enumeration but delays deletion until both scanning and all copy tasks succeed')
   seed('move-fail/',4);gate('move-fail/',True);job=begin('move-fail/','move-fail/','move');assert list_held.wait(20);wait(lambda:exists('target-bucket','move-fail/000'));assert exists('source-bucket','move-fail/000');list_release.set();status=wait(lambda:(lambda s:s if s['state']=='failed' else None)(rpc('/v1/jobs/'+job)));assert status['scan_error'];assert all(exists('source-bucket',f'move-fail/{i:03}') for i in range(4));ungate();stop(worker)
   passed.append('a later LIST failure retains verified destination progress, reports scan_error and never permits move source deletion')
   try:rpc('/v1/jobs/'+job+'/retry',{});raise AssertionError('incomplete scan retry accepted')
   except urllib.error.HTTPError as e:assert e.code==400
   passed.append('an incomplete scan cannot be retried as if its source membership were complete')
   seed('live/',8);reset_data('live/');worker=start_worker();job=begin('live/','live/');wait(lambda:len(active())==1);limits(3,3);wait(lambda:len(active())==3);assert rpc('/v1/jobs/'+job)['concurrency_limit']==3
   first=sorted(active());limits(1,1);time.sleep(1.2);assert len(active())==3
   for key in first:release_one(key)
   wait(lambda:rpc('/v1/jobs/'+job)['done']>=3);wait(lambda:len(active())==1);limits(0,0);time.sleep(1.1)
   for key in active():release_one(key)
   wait(lambda:rpc('/v1/jobs/'+job)['running']==0);before=len(state['starts']);time.sleep(1);assert len(state['starts'])==before
   for incomplete in ('', '[runtim]\njob_transfers=99\n'):
    runtime.write_text(incomplete);time.sleep(.8);assert len(state['starts'])==before and rpc('/v1/jobs/'+job)['concurrency_limit']==0
   runtime.write_text('[runtime]\nworker_transfers="broken"\njob_transfers=99\n');time.sleep(1);assert len(state['starts'])==before and rpc('/v1/jobs/'+job)['concurrency_limit']==0
   limits(2,2);data_all.set();wait(lambda:complete(job));stop(worker);state['data_prefix']=None
   passed.append('master file edits raise concurrency 1->3, lower 3->1 by draining, pause at 0 and resume; malformed edits retain the last valid limits')
   seed('override/',5);reset_data('override/');limits(4,0);wait(lambda:rpc('/v1/runtime')['job_transfers']==0);worker=start_worker();job=begin('override/','override/');limits(4,8,f'[runtime.jobs."{job}"]\ntransfers=1\n');wait(lambda:len(active())==1);time.sleep(.7);assert len(active())==1 and rpc('/v1/jobs/'+job)['concurrency_limit']==1;data_all.set();wait(lambda:complete(job));stop(worker);state['data_prefix']=None
   passed.append('per-job runtime table overrides the default global per-job concurrency across worker slots')
   # Node-local runtime files work independently of the master's default slots.
   seed('node-local/',6);reset_data('node-local/');limits(4,8);wait(lambda:rpc('/v1/runtime')['job_transfers']==8)
   node_runtime=root/'node-runtime.toml';node_runtime.write_text('[runtime]\nworker_transfers=0\n')
   node_worker=subprocess.Popen([binary,'--config',str(config),'--runtime-config',str(node_runtime),'worker','--coordinator',url,'--worker-id','node-c','--transfers','4'],env=env,stdout=log,stderr=log);processes.append(node_worker)
   job=begin('node-local/','node-local/');time.sleep(.8);assert not active();node_runtime.write_text('[runtime]\nworker_transfers=2\n');wait(lambda:len(active())==2)
   limits(4,8,'[runtime.workers."node-c"]\ntransfers=1\n');wait(lambda:rpc('/v1/runtime?worker_id=node-c')['worker_override']==1);time.sleep(.8)
   for key in active():release_one(key)
   wait(lambda:rpc('/v1/jobs/'+job)['done']>=2);wait(lambda:len(active())==1);time.sleep(.6);assert len(active())==1
   data_all.set();wait(lambda:complete(job));stop(node_worker);state['data_prefix']=None;limits(4,8)
   passed.append('node-local runtime file pauses at zero and raises to two slots; a master per-worker override then takes priority and drains to one')
   state['deny_target_list']=True
   seed('nolisting/',2)
   run('copy','src:nolisting/','dst:nolisting/','--dry-run')
   run('copy','src:nolisting/','dst:nolisting/')
   run('move','src:nolisting/','dst:atomic/','--atomic-scan')
   assert all(exists('target-bucket',f'{prefix}/{i:03}') for prefix in ['nolisting','atomic'] for i in range(2))
   run('sync','src:nolisting/','dst:nolisting/','--dry-run',ok=False)
   state['deny_target_list']=False
   passed.append('copy and move work without target LIST, sync still requires it')
   seed('ordered/',24);state.update(head_count=0,head_peak=0)
   ordered=root/'ordered';ordered.mkdir()
   (ordered/'keys.txt').write_text(''.join(f'{i:03}\n' for i in range(24)))
   preview=json.loads(run('copy','src:ordered/','dst:ordered/','--list-directory',ordered,'--dry-run').stdout)
   assert 2<=state['head_peak']<=8 and [t['object']['key'] for t in preview['tasks']]==[f'{i:03}' for i in range(24)]
   (ordered/'keys.txt').unlink()
   (ordered/'bad.csv').write_text('Key,Size\n000,1000\n001,6\n')
   run('copy','src:ordered/','dst:ordered/','--list-directory',ordered,ok=False)
   assert not exists('target-bucket','ordered/001')
   passed.append('concurrent metadata checks retain input order and a failed first row blocks later publications')
   # Mixed directory: a headerless report sorts before the Manifest that references it.
   for name in ['a','b','c','d']:s3.put_object(Bucket='source-bucket',Key='listed/'+name,Body=name.encode())
   def put(key,data):s3.put_object(Bucket='inventory-bucket',Key=key,Body=data)
   put('mixed/00-empty.csv',b'')
   put('mixed/01.txt',b'a\nb\n');put('mixed/02.csv',b'Key,Size\nb,1\nc,1\n')
   csvbytes=b'source-bucket,listed%2Fc,1\nsource-bucket,listed%2Fd,1\n';compressed=gzip.compress(csvbytes,mtime=0);put('mixed/00.csv.gz',compressed)
   doc={'sourceBucket':'source-bucket','destinationBucket':'inventory-bucket','fileFormat':'CSV','fileSchema':'Bucket,Key,Size','files':[{'key':'mixed/00-empty.csv','size':0,'inventoriedRecord':0},{'key':'mixed/00.csv.gz','size':len(compressed),'MD5checksum':hashlib.md5(compressed).hexdigest(),'inventoriedRecord':2}]};body=json.dumps(doc).encode();put('mixed/99-manifest.json',body);put('mixed/99-manifest.checksum',hashlib.md5(body).hexdigest().encode())
   limits(2,4);state['deny_list']='listed/';worker=start_worker();job=json.loads(run('submit','src:listed/','dst:listed/','--list-directory','inv:mixed/','--coordinator',url).stdout)['job_id'];wait(lambda:complete(job));assert all(exists('target-bucket','listed/'+n) for n in ['a','b','c','d']);assert rpc('/v1/jobs/'+job)['done']==4;inputs=rpc('/v1/jobs/'+job+'/inputs')['inputs'];assert all(i['state'] in ['done','referenced'] for i in inputs);stop(worker);state['deny_list']=None
   passed.append('mixed list directory discovers text, header CSV, gzip and Manifest references, defers headerless reports and deduplicates object tasks without source LIST')
   state['deny_inventory_list']=True
   explicit=root/'explicit-manifest'
   put('mixed/read-only.json',body)
   run('copy','src:listed/',explicit,'--inventory-manifest','inv:mixed/read-only.json')
   assert {p.name:p.read_bytes() for p in explicit.iterdir()}=={'c':b'c','d':b'd'}
   state['deny_inventory_list']=False
   passed.append('explicit manifest copy succeeds with inventory bucket LIST denied')
   local=root/'local-src';local.mkdir();listing=root/'local-lists';listing.mkdir();target=root/'local-out';payload=bytes(range(256))*65536
   for i in range(12):(local/f'{i:02}').write_bytes(payload)
   for n in range(3):(listing/f'part-{n}.txt').write_text(''.join(f'{i:02}\n' for i in range(n*4,(n+1)*4)))
   proc=subprocess.Popen([binary,'filecopy',str(local)+'/',str(target),'--list-directory',str(listing),'--list-format','keys','--processes','2','--jobs','2','--db',str(root/'local.db')],env=env,stdout=subprocess.PIPE,stderr=log);processes.append(proc);peak=0
   while proc.poll() is None:peak=max(peak,len(list(target.glob('.rustclone-file-*'))) if target.exists() else 0);time.sleep(.001)
   out,_=proc.communicate(timeout=10);assert proc.returncode==0,(out,(root/'services.log').read_text()[-2000:]);assert peak>=3,peak;assert all((target/f'{i:02}').read_bytes()==payload for i in range(12))
   passed.append(f'local list-directory run uses two OS processes with two slots each and observes {peak} simultaneous verified temporary outputs')
   raw=root/'raw-lists';raw.mkdir();(local/'raw + %2F').write_bytes(b'raw');(raw/'part').write_text('"raw + %2F",3\n');run('filecopy',str(local)+'/',root/'raw-out','--list-directory',raw,'--list-format','csv','--list-schema','Key,Size','--list-raw-keys','--list-key-mode','relative',configured=False);assert (root/'raw-out'/'raw + %2F').read_bytes()==b'raw'
   passed.append('suffixless headerless CSV partitions accept explicit schema and preserve raw percent/plus keys')
   # Both master and a multi-process worker remain alive after their launchers exit.
   stop(master);limits(3,0);mpid=root/'master.pid';wpid=root/'worker.pid'
   info=json.loads(run('--runtime-config',runtime,'master','--listen',f'127.0.0.1:{cp}','--db',root/'background.db','--daemon','--pid-file',mpid,'--log-file',root/'master.log').stdout);background.append(mpid);wait(lambda:rpc('/v1/capabilities'))
   run('master','--listen',f'127.0.0.1:{port()}','--db',root/'duplicate.db','--daemon','--pid-file',mpid,'--log-file',root/'duplicate.log',ok=False)
   seed('background/',8);reset_data('background/');worker_info=json.loads(run('worker','--coordinator',url,'--worker-id','node-b','--processes','2','--transfers','3','--daemon','--pid-file',wpid,'--log-file',root/'worker.log').stdout);background.append(wpid)
   job=begin('background/','background/');time.sleep(.7);assert not active();limits(3,4);wait(lambda:len(active())==4)
   children=subprocess.check_output(['ps','-axo','ppid=,pid='],text=True);assert sum(int(line.split()[0])==worker_info['pid'] for line in children.splitlines() if line.split())==2
   data_all.set();wait(lambda:complete(job));assert json.loads(run('process','status','--pid-file',mpid,configured=False).stdout)['running'];run('process','stop','--pid-file',wpid,configured=False);wait(lambda:not json.loads(run('process','status','--pid-file',wpid,configured=False).stdout)['running'])
   wait(lambda:not any(int(line.split()[0])==worker_info['pid'] for line in subprocess.check_output(['ps','-axo','ppid=,pid='],text=True).splitlines() if line.split()))
   supervisor=subprocess.Popen([binary,'--config',str(config),'worker','--coordinator',url,'--worker-id','orphan-check','--processes','2','--transfers','1'],env=env,stdout=log,stderr=log);processes.append(supervisor)
   def owned_children():return [int(line.split()[1]) for line in subprocess.check_output(['ps','-axo','ppid=,pid='],text=True).splitlines() if line.split() and int(line.split()[0])==supervisor.pid]
   orphan_pids=wait(lambda:(lambda ids:ids if len(ids)==2 else None)(owned_children()));time.sleep(.7);supervisor.kill();supervisor.wait(timeout=10)
   def alive(pid):
    try:os.kill(pid,0);return True
    except ProcessLookupError:return False
   wait(lambda:not any(alive(pid) for pid in orphan_pids))
   run('process','stop','--pid-file',mpid,configured=False);wait(lambda:not json.loads(run('process','status','--pid-file',mpid,configured=False).stdout)['running'])
   passed.append('detached master and worker supervisor survive launcher exit, enforce singleton PID ownership, run two real worker processes and obey live global limits')
   passed.append('process status/stop controls detached services and waits for their owned worker processes to exit')
   passed.append('SIGKILL of a worker supervisor triggers parent-loss detection in both child processes; no orphan worker survives')
  finally:
   list_release.set();data_all.set()
   for gate_event in list(state['gates'].values()):gate_event.set()
   for path in reversed(background):
    try:run('process','stop','--pid-file',path,configured=False)
    except Exception:pass
   for proc in reversed(processes):stop(proc)
   for server in servers:server.shutdown();server.server_close()
 print(json.dumps({'passed':passed,'not_run':[],'scope':'Independent S3/Moto gateway, real CLI processes, streaming barriers, hot-reloaded concurrency, list-directory discovery and Unix detached lifecycle; physical multi-host and production object storage were not exercised.','known_limits':['Streaming failures preserve copied destination objects; incomplete scans require a fresh submission after cancelling the old job.','Concurrency decreases drain existing work; they do not terminate valid in-flight files.','Metadata listing remains provider-dependent and is not a point-in-time bucket snapshot.','Multi-process filesystem copies need shared paths and consistent metadata; concurrency is across complete files.']},ensure_ascii=False,indent=2))
if __name__=='__main__':main()
