#!/usr/bin/env python3
"""Native filesystem copy naming, real concurrency, grouped leases and recovery."""
import argparse,hashlib,json,os,shutil,sqlite3,subprocess,tempfile,threading,time,urllib.error,urllib.request
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from pathlib import Path
from comparison_e2e import port,stop

def main():
    ap=argparse.ArgumentParser();ap.add_argument('--binary',required=True);ap.add_argument('--previous-binary');ap.add_argument('--rsync',default='/usr/bin/rsync');a=ap.parse_args()
    binary=str(Path(a.binary).resolve());previous=str(Path(a.previous_binary).resolve()) if a.previous_binary else None;reference=shutil.which(a.rsync) or a.rsync
    if previous:assert subprocess.check_output([previous,'--version'],text=True).strip()=='rustclone 0.25.0'
    env={k:v for k,v in os.environ.items() if not k.startswith(('RCLONE_','AWS_'))};env.update(RUSTCLONE_RCLONE_BIN='/must-not-run-rclone',RUSTCLONE_CLUSTER_TOKEN='filecopy-fixture-cluster-token');passed=[];not_run=[];processes=[];servers=[]
    def contents(root):return {str(p.relative_to(root)):hashlib.sha256(p.read_bytes()).hexdigest() for p in root.rglob('*') if p.is_file() and not p.name.startswith('.rustclone-file-')}
    with tempfile.TemporaryDirectory(prefix='rustclone-filecopy-') as tmp,open(Path(tmp)/'services.log','w') as log:
        root=Path(tmp);db=root/'distributed.db';cp=port();url=f'http://127.0.0.1:{cp}';gates={k:threading.Event() for k in ['a','b']};release=threading.Event();state={'groups':[],'heartbeats':{'a':0,'b':0},'drop_finish':False};lock=threading.Lock()
        def run(*args,ok=True,selected=binary):
            r=subprocess.run([selected,*map(str,args)],env=env,capture_output=True,timeout=180);assert (r.returncode==0)==ok,(args,r.returncode,r.stderr.decode(errors='replace'),(root/'services.log').read_text()[-1500:]);return r
        def rpc(path,data=None,headers=None,base=url):
            req=urllib.request.Request(base+path,data=json.dumps(data).encode() if data is not None else None,headers={'Authorization':'Bearer '+env['RUSTCLONE_CLUSTER_TOKEN'],'Content-Type':'application/json',**(headers or {})});return json.load(urllib.request.urlopen(req,timeout=10))
        def coordinator(selected=binary,database=db,strict=False):
            p=subprocess.Popen([selected,'serve','--listen',f'127.0.0.1:{cp}','--db',str(database),'--lease-seconds','1']+(['--strict-fencing'] if strict else []),env=env,stdout=log,stderr=log);processes.append(p);deadline=time.monotonic()+20
            while True:
                try:rpc('/v1/capabilities');return p
                except OSError:assert p.poll() is None and time.monotonic()<deadline;time.sleep(.05)
        def worker(base=url,selected=binary,jobs=2):
            p=subprocess.Popen([selected,'worker','--coordinator',base,'--transfers',str(jobs),'--idle-exit-seconds','2'],env=env,stdout=log,stderr=log);processes.append(p);return p
        def proxy(label):
            class Proxy(BaseHTTPRequestHandler):
                def log_message(self,*args):pass
                def request(self):
                    body=self.rfile.read(int(self.headers.get('Content-Length','0')))
                    if self.path=='/v1/finish' and not gates[label].is_set():
                        gates[label].set();release.wait(timeout=45)
                        if state['drop_finish']:
                            self.send_response(503);self.send_header('Content-Length','0');self.end_headers();return
                    req=urllib.request.Request(url+self.path,data=body if self.command=='POST' else None,method=self.command,headers={k:v for k,v in self.headers.items() if k.lower() not in ['host','content-length','connection']})
                    try:r=urllib.request.urlopen(req,timeout=20)
                    except urllib.error.HTTPError as e:r=e
                    data=r.read()
                    if self.path=='/v1/claim' and r.status==200:
                        item=json.loads(data);group=([item['lease']] if item.get('lease') else [])+item.get('prefetched',[])
                        if group:
                            with lock:state['groups'].append((label,group))
                    if self.path=='/v1/filecopy/heartbeat':
                        with lock:state['heartbeats'][label]+=1
                    self.send_response(r.status);self.send_header('Content-Length',str(len(data)));self.end_headers()
                    try:self.wfile.write(data)
                    except (BrokenPipeError,ConnectionResetError):pass
                do_GET=do_POST=request
            server=ThreadingHTTPServer(('127.0.0.1',port()),Proxy);servers.append(server);threading.Thread(target=server.serve_forever,daemon=True).start();return f'http://127.0.0.1:{server.server_port}'
        try:
            # Reference path semantics only; rsync is never a native runtime dependency.
            reference_version=subprocess.check_output([reference,'--version'],text=True).splitlines()[:2]
            for kind in ['file-new','file-existing','file-directory','file-trailing-directory','directory-new','directory-existing','directory-contents','directory-trailing-new']:
                case=root/kind;src=case/'source';src.mkdir(parents=True);(src/'nested').mkdir();(src/'nested'/'中文 + %2F.txt').write_bytes(b'raw names');(src/'one').write_bytes(b'good');(src/'zero').write_bytes(b'')
                ours=case/'ours';theirs=case/'reference'
                if kind in ['file-existing','file-directory','directory-existing','directory-contents']:
                    for target in [ours,theirs]:
                        if kind=='file-existing':target.write_bytes(b'old target')
                        else:target.mkdir()
                source=str(src/'one') if kind.startswith('file-') else str(src)
                if kind in ['directory-contents','directory-trailing-new']:source+='/'
                suffix='/' if kind=='file-trailing-directory' else ''
                run('filecopy',source,str(ours)+suffix,'--jobs','3','--ignore-times')
                subprocess.run([reference,'-rtp',source,str(theirs)+suffix],check=True,capture_output=True,timeout=20)
                if ours.is_file():assert ours.read_bytes()==theirs.read_bytes()
                else:assert contents(ours)==contents(theirs),(kind,contents(ours),contents(theirs))
                passed.append(kind+' matches reference single-source file/directory target naming and bytes')
            src=root/'controls';src.mkdir();(src/'a.keep').write_bytes(b'a');(src/'b.tmp').write_bytes(b'b')
            dry=root/'dry';run('filecopy',str(src)+'/',dry,'--dry-run');assert not dry.exists()
            run('filecopy',str(src)+'/',root/'filtered','--include','*.keep');assert set(contents(root/'filtered'))=={'a.keep'}
            passed.append('filesystem dry-run makes no destination and directory filters retain the selected file set')
            for args in [('filecopy',src,root/'bad','--jobs','0'),('filecopy',src,root/'bad','--batch-files','0'),('filecopy',src,root/'bad','--batch-files','129'),('filecopy',src,root/'bad','--batch-bytes','0'),('filecopy',src,src/'nested'),('filecopy',src,root/'bad','--db',src/'queue.db')]:run(*args,ok=False)
            assert not (src/'queue.db').exists();assert not (root/'bad').exists();passed.append('invalid concurrency/partition limits, overlap and a queue inside the source fail before destination writes')
            symlink=root/'symlink';symlink.symlink_to(src/'a.keep');run('filecopy',symlink,root/'bad',ok=False);run('filecopy',src/'a.keep',symlink,ok=False);assert (src/'a.keep').read_bytes()==b'a'
            linked_dir=root/'linked-directory';linked_dir.symlink_to(src,target_is_directory=True);run('filecopy',str(linked_dir)+'/',root/'bad',ok=False);run('filecopy',src/'a.keep',str(linked_dir)+'/',ok=False)
            passed.append('source and destination symlinks are rejected without changing their referents')
            parallel=root/'parallel-source';parallel.mkdir();target=root/'parallel-target';local_db=root/'local.db'
            payload=bytes(range(256))*32768
            for i in range(12):(parallel/f'file-{i:02}').write_bytes(payload+bytes([i]))
            process=subprocess.Popen([binary,'filecopy',str(parallel)+'/',str(target),'--jobs','4','--db',str(local_db)],env=env,stdout=subprocess.PIPE,stderr=log);processes.append(process);peak_temporary=peak_leases=0
            while process.poll() is None:
                peak_temporary=max(peak_temporary,len(list(target.rglob('.rustclone-file-*'))) if target.exists() else 0)
                try:
                    with sqlite3.connect(local_db,timeout=.1) as con:peak_leases=max(peak_leases,con.execute("SELECT COUNT(*) FROM tasks WHERE state='running'").fetchone()[0])
                except sqlite3.OperationalError:pass
                time.sleep(.002)
            out,_=process.communicate(timeout=10);assert process.returncode==0,(out,(root/'services.log').read_text()[-1000:]);status=json.loads(out);assert 2<=peak_temporary<=4 and 2<=peak_leases<=4,(peak_temporary,peak_leases);assert contents(parallel)==contents(target)
            assert all(p.stat().st_mtime_ns==(target/p.name).stat().st_mtime_ns and p.stat().st_mode&0o7777==(target/p.name).stat().st_mode&0o7777 for p in parallel.iterdir())
            with sqlite3.connect(local_db) as con:assert con.execute('SELECT COUNT(*) FROM tasks WHERE receipt IS NOT NULL').fetchone()[0]==12
            inode={p.name:p.stat().st_ino for p in target.iterdir()};run('filecopy','--resume',status['id'],'--db',local_db,'--jobs','2');assert inode=={p.name:p.stat().st_ino for p in target.iterdir()}
            passed.append(f'local jobs=4 creates genuinely concurrent temporary outputs (peak {peak_temporary}) and bounded live leases (peak {peak_leases}); completed resume preserves destination inodes')
            crash_source=root/'crash-source';crash_source.mkdir();crash_target=root/'crash-target';crash_db=root/'crash.db'
            for i in range(6):
                with (crash_source/f'{i:02}').open('wb') as f:f.truncate(32*1024*1024)
            process=subprocess.Popen([binary,'filecopy',str(crash_source)+'/',str(crash_target),'--jobs','1','--db',str(crash_db)],env=env,stdout=subprocess.PIPE,stderr=log);processes.append(process);deadline=time.monotonic()+30
            while True:
                try:
                    with sqlite3.connect(crash_db) as con:
                        done=dict(con.execute("SELECT id,attempts FROM tasks WHERE state='done'"));crash_job=con.execute('SELECT id FROM jobs').fetchone()[0]
                    if done and list(crash_target.glob('.rustclone-file-*')):break
                except (sqlite3.OperationalError,TypeError):pass
                assert process.poll() is None and time.monotonic()<deadline;time.sleep(.001)
            process.kill();process.communicate(timeout=10)
            run('filecopy','--resume',crash_job,'--db',crash_db,'--jobs','3');assert contents(crash_source)==contents(crash_target)
            with sqlite3.connect(crash_db) as con:
                assert all(con.execute('SELECT attempts FROM tasks WHERE id=?',(task,)).fetchone()[0]==attempts for task,attempts in done.items())
            passed.append('SIGKILL of a persistent local run resumes after lease expiry, preserving completed file attempts and completing all remaining files')
            policy_source=root/'policy-source';policy_target=root/'policy-target';policy_source.write_bytes(b'good');instant=1700000000000000000
            for flag in [None,'--size-only','--ignore-existing','--checksum']:
                policy_target.write_bytes(b'evil');os.utime(policy_source,ns=(instant,instant));os.utime(policy_target,ns=(instant,instant));args=['filecopy',policy_source,policy_target]
                if flag:args.append(flag)
                result=json.loads(run(*args).stdout);assert policy_target.read_bytes()==(b'good' if flag=='--checksum' else b'evil');assert result.get('skipped',0)==(0 if flag=='--checksum' else 1)
                passed.append((flag or 'default time/size')+' filesystem comparison retains its documented transfer/skip behavior')
            # Force a source mutation after temporary output starts; old target must survive.
            unstable=root/'unstable';size=256*1024*1024
            with unstable.open('wb') as f:f.truncate(size)
            old=root/'stable-target';old.write_bytes(b'old target');failure_db=root/'failure.db';original=unstable.stat()
            process=subprocess.Popen([binary,'filecopy',str(unstable),str(old),'--jobs','1','--db',str(failure_db),'--ignore-times'],env=env,stdout=subprocess.PIPE,stderr=log);processes.append(process);deadline=time.monotonic()+30
            while not list(root.glob('.rustclone-file-*')):
                assert process.poll() is None and time.monotonic()<deadline;time.sleep(.001)
            with unstable.open('ab') as f:f.write(b'changed')
            process.communicate(timeout=60);assert process.returncode!=0 and old.read_bytes()==b'old target'
            with sqlite3.connect(failure_db) as con:failed_job=con.execute('SELECT id FROM jobs').fetchone()[0]
            with unstable.open('r+b') as f:f.truncate(size)
            os.utime(unstable,ns=(original.st_atime_ns,original.st_mtime_ns));run('filecopy','--resume',failed_job,'--db',failure_db,'--jobs','2');assert old.stat().st_size==size and hashlib.file_digest(old.open('rb'),'sha256').hexdigest()==hashlib.file_digest(unstable.open('rb'),'sha256').hexdigest()
            passed.append('source mutation during copy fails without publishing over the old target; restoring the frozen source permits failed-job resume')
            coord=coordinator();assert rpc('/v1/capabilities')['filecopy_submission_protocol']==18
            tree=root/'distributed-source';tree.mkdir();destination=root/'distributed-target'
            for i in range(514):(tree/f'{i:05}').write_bytes(b'payload')
            (tree/'oversized').write_bytes(b'x'*70);(tree/'zero').write_bytes(b'')
            job=json.loads(run('filecopy-submit',str(tree)+'/',destination,'--coordinator',url,'--batch-files','3','--batch-bytes','64').stdout)['job_id']
            if previous:
                old_worker=worker(selected=previous,jobs=1);assert old_worker.wait(timeout=20)==0
                with sqlite3.connect(db) as con:assert con.execute('SELECT SUM(attempts) FROM tasks WHERE job_id=?',(job,)).fetchone()[0]==0
                passed.append('actual v0.25 Worker cannot lease new filesystem tasks even with identical storage configuration')
            else:not_run.append('previous worker/coordinator compatibility needs --previous-binary')
            workers=[worker(proxy('a')),worker(proxy('b'))];assert all(gates[k].wait(timeout=30) for k in ['a','b']);time.sleep(1.5)
            with sqlite3.connect(db) as con:
                assert con.execute('SELECT MAX(attempts) FROM tasks WHERE job_id=?',(job,)).fetchone()[0]==1
                completed=dict(con.execute("SELECT id,attempts FROM tasks WHERE job_id=? AND state='done'",(job,)));assert completed
            assert all(state['heartbeats'][k]>=2 for k in ['a','b']),state
            assert any(len(group)>1 for _,group in state['groups'])
            for _,group in state['groups']:
                assert len(group)<=3
                total=sum(x['task']['object']['size'] for x in group);assert total<=64 or len(group)==1
            passed.append('two worker processes copy independent files concurrently; partitions respect file/byte limits and renew prefetched leases while a finish report is blocked beyond its original lease')
            for p in workers:stop(p)
            stop(coord);state['drop_finish']=True;release.set();time.sleep(1.1);coord=coordinator();workers=[worker(),worker()]
            run('status',job,'--wait','--coordinator',url);assert all(p.wait(timeout=20)==0 for p in workers);assert contents(tree)==contents(destination)
            with sqlite3.connect(db) as con:
                for task,attempts in completed.items():assert con.execute('SELECT attempts FROM tasks WHERE id=?',(task,)).fetchone()[0]==attempts
                assert con.execute('SELECT MAX(attempts) FROM tasks WHERE job_id=?',(job,)).fetchone()[0]>=2
            passed.append('worker shutdown and coordinator restart reclaim unfinished partition members while completed files retain their original attempt counts')
            single=tree/'00000';renamed=root/'distributed-renamed';one=json.loads(run('filecopy-submit',single,renamed,'--coordinator',url).stdout)['job_id'];p=worker();run('status',one,'--wait','--coordinator',url);assert p.wait(timeout=20)==0 and renamed.read_bytes()==b'payload';passed.append('distributed file-to-file submission keeps an explicit destination filename')
            # Crash between the atomic rename and the acknowledgement.
            stop(coord)
            coord=coordinator(strict=True)
            assert rpc('/v1/capabilities')['publication_protocol']==1
            gates['c']=threading.Event()
            state['heartbeats']['c']=0
            release.clear()
            uncertain=root/'uncertain'
            lost=json.loads(run('filecopy-submit',single,uncertain,'--coordinator',url).stdout)['job_id']
            p=worker(proxy('c'),jobs=1)
            assert gates['c'].wait(timeout=15) and uncertain.read_bytes()==b'payload'
            inode=uncertain.stat().st_ino
            stop(p)
            release.set()
            stop(coord)
            time.sleep(1.1)
            coord=coordinator(strict=True)
            p=worker()
            assert p.wait(timeout=15)==0
            assert rpc('/v1/jobs/'+lost)['state']=='failed'
            assert uncertain.stat().st_ino==inode
            with sqlite3.connect(db) as con:
                assert con.execute('SELECT attempts,publishing FROM tasks WHERE job_id=?',(lost,)).fetchone()==(1,1)
            passed.append('lost finish after atomic rename survives coordinator restart without dispatching a second writer')
            run('filecopy-submit','unknown:remote',root/'bad','--coordinator',url,ok=False)
            raw={'source':str(single),'destination':str(root/'raw-target'),'mode':'copy','transfer':{'file_jobs':{'batch_files':3,'batch_bytes':64}}}
            for protocol in ['17','18']:
                if protocol=='18':raw['mode']='sync'
                try:rpc('/v1/jobs',raw,{'X-Rustclone-Submission':protocol});raise AssertionError('invalid filecopy request accepted')
                except urllib.error.HTTPError as e:assert e.code in [400,426]
            passed.append('raw unsupported protocol, destructive mode and storage-remote filecopy submissions are rejected')
            stop(coord)
            if previous:
                old_db=root/'old.db';coord=coordinator(previous,old_db);run('filecopy-submit',single,root/'old-target','--coordinator',url,ok=False)
                with sqlite3.connect(old_db) as con:assert con.execute('SELECT COUNT(*) FROM jobs').fetchone()[0]==0
                stop(coord);passed.append('new client rejects an actual v0.25 coordinator before creating filesystem jobs')
        finally:
            release.set()
            for p in reversed(processes):stop(p)
            for server in servers:server.shutdown();server.server_close()
    print(json.dumps({'passed':passed,'not_run':not_run,'reference':reference_version,'scope':'Native filesystem file-to-file and directory copy, bounded concurrent file tasks, partition heartbeats and durable local/distributed recovery; separate processes on one shared filesystem, not physical multi-host validation.','known_limits':['Parallelism is across complete files; a single file is not split across workers.','Distributed workers must share the same source/destination paths, storage configuration and consistent inode/size/mtime metadata views.','Not rsync wire/delta protocol or complete rsync metadata, ACL, owner, hardlink, symlink and empty-directory semantics.','Plain filesystem walks require a fresh scan after interrupted planning.','SIGKILL can leave uniquely named temporary files; storage-side fencing and automatic orphan retention/cleanup are not implemented.','Native default comparison can skip same-size/same-time content differences; actual transfers verify temporary SHA256 before atomic rename.']},ensure_ascii=False,indent=2))

if __name__=='__main__':main()
