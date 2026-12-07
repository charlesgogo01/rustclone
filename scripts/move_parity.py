#!/usr/bin/env python3
"""Compare native move/moveto and exercise durable two-phase move recovery."""
import argparse
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import shutil
import socket
import sqlite3
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.request


def free_port():
    with socket.socket() as s:s.bind(('127.0.0.1',0));return s.getsockname()[1]


def stop(p):
    if p.poll() is None:
        p.terminate()
        try:p.wait(timeout=5)
        except subprocess.TimeoutExpired:p.kill();p.wait()


def files(path):return {str(p.relative_to(path)):p.read_bytes() for p in path.rglob('*') if p.is_file()} if path.exists() else {}


def main():
    parser=argparse.ArgumentParser();parser.add_argument('--binary',default='target/debug/rustclone');parser.add_argument('--rclone',required=True);parser.add_argument('--s3',action='store_true');args=parser.parse_args()
    native=str(Path(args.binary).resolve());reference=str(Path(args.rclone).resolve());passed=[];processes=[]
    with tempfile.TemporaryDirectory(prefix='move-parity-') as temporary:
        root=Path(temporary);env={k:v for k,v in os.environ.items() if not k.startswith('RCLONE_')};env.update(RUSTCLONE_RCLONE_BIN=str(root/'must-not-run-rclone'),RUSTCLONE_CLUSTER_TOKEN='move-fixture-cluster-token')
        log=(root/'cluster.log').open('w')
        def run(*argv,ok=True,extra_env=None):
            r=subprocess.run([native,*map(str,argv)],env=env if extra_env is None else dict(env,**extra_env),capture_output=True,timeout=180)
            assert (r.returncode==0)==ok,(argv,r.returncode,r.stderr.decode(errors='replace'),(root/'cluster.log').read_text()[-1500:])
            return r.stdout
        try:
            for case,command,flags in [('directory','move',[]),('directory-renamed','moveto',[]),('identical','move',[]),('filtered','move',['--include','*.txt']),('file-list','move',['--files-from','FILE_LIST']),('file-to-directory','move',[]),('file-renamed','moveto',[]),('dry-directory','move',['--dry-run']),('dry-file','moveto',['--dry-run'])]:
                outputs=[]
                for label,binary in [('native',native),('reference',reference)]:
                    base=root/(case+'-'+label);src=base/'source';dst=base/'target';(src/'nested').mkdir(parents=True)
                    for key,data in {'a.txt':b'first','skip.bin':b'leave when filtered','nested/b.txt':b'second',' raw %2F 中文.txt ':b'raw','zero':b''}.items():(src/key).write_bytes(data)
                    (src/'empty/deep').mkdir(parents=True)
                    argv_flags=list(flags)
                    if 'FILE_LIST' in argv_flags:
                        file_list=base/'selected.txt';file_list.write_text('a.txt\nnested/b.txt\n');argv_flags[argv_flags.index('FILE_LIST')]=str(file_list)
                    if not case.startswith('dry'):
                        dst.mkdir();(dst/'extra').write_bytes(b'keep extra')
                    if case=='identical':(dst/'a.txt').write_bytes(b'first')
                    source=src/'a.txt' if case in ('file-to-directory','file-renamed','dry-file') else src
                    target=dst/'new/name.bin' if case in ('file-renamed','dry-file') else dst
                    original=files(src)
                    r=subprocess.run([binary,'--config','',command,str(source),str(target),'--transfers','2',*argv_flags],env=env,capture_output=True,timeout=120)
                    assert r.returncode==0,(case,label,r.stderr.decode(errors='replace'))
                    if case.startswith('dry'):assert files(src)==original and not dst.exists()
                    outputs.append((files(src),files(dst)))
                assert outputs[0]==outputs[1],(case,outputs)
                passed.append('upstream file-state parity: '+case)
            legacy=root/'legacy.conf';legacy.write_text('[disk]\ntype=local\n')
            bridge_config=root/'bridge.toml';bridge_config.write_text(f'rclone_config={json.dumps(str(legacy))}\n[bridges.legacy]\npath={json.dumps("disk:"+str(root/"bridge-store"))}\n')
            original=root/'bridge-source';original.write_bytes(b'bridge move content')
            run('--config',bridge_config,'moveto',original,'legacy:nested/file',extra_env={'RUSTCLONE_RCLONE_BIN':reference})
            assert not original.exists() and (root/'bridge-store/nested/file').read_bytes()==b'bridge move content'
            run('--config',bridge_config,'moveto','legacy:nested/file',root/'bridge-restored',extra_env={'RUSTCLONE_RCLONE_BIN':reference})
            assert not (root/'bridge-store/nested/file').exists() and (root/'bridge-restored').read_bytes()==b'bridge move content'
            passed.append('optional bridge move verifies and removes exact source names in both native/bridge directions')
            # Older coordinators must not receive a destructive move submission.
            class Old(BaseHTTPRequestHandler):
                posts=0
                def log_message(self,*a):pass
                def do_GET(self):
                    self.send_response(200);self.end_headers();self.wfile.write(b'{"submission_protocol":3,"worker_protocol":2}')
                def do_POST(self):Old.posts+=1;self.send_response(500);self.end_headers()
            old=ThreadingHTTPServer(('127.0.0.1',0),Old);thread=threading.Thread(target=old.serve_forever,daemon=True);thread.start()
            try:run('submit',root/'old-source',root/'old-target','--mode','move','--coordinator',f'http://127.0.0.1:{old.server_port}',ok=False);assert Old.posts==0
            finally:old.shutdown();old.server_close();thread.join()
            passed.append('old coordinator capability rejection happens before any move POST')
            coord_port=free_port();base=f'http://127.0.0.1:{coord_port}';db=root/'queue.db'
            def api(path,body=None,worker='3',submission='4',expected=200):
                headers={'Authorization':'Bearer '+env['RUSTCLONE_CLUSTER_TOKEN'],'Content-Type':'application/json','X-Rustclone-Protocol':worker}
                if submission is not None:headers['X-Rustclone-Submission']=submission
                req=urllib.request.Request(base+path,data=None if body is None else json.dumps(body).encode(),headers=headers)
                try:
                    with urllib.request.urlopen(req,timeout=10) as response:status=response.status;data=response.read()
                except urllib.error.HTTPError as e:status=e.code;data=e.read()
                assert status==expected,(path,status,data)
                return json.loads(data) if status==200 else data
            def coordinator(config=None):
                argv=[native]
                if config:argv+=['--config',str(config)]
                p=subprocess.Popen([*argv,'serve','--listen',f'127.0.0.1:{coord_port}','--db',str(db),'--lease-seconds','2'],env=env,stdout=log,stderr=log);processes.append(p)
                deadline=time.monotonic()+20
                while True:
                    try:
                        with urllib.request.urlopen(urllib.request.Request(base+'/v1/capabilities',headers={'Authorization':'Bearer '+env['RUSTCLONE_CLUSTER_TOKEN']}),timeout=.2):return p
                    except OSError:
                        assert p.poll() is None and time.monotonic()<deadline,'coordinator startup';time.sleep(.05)
            coord=coordinator()
            src=root/'negotiation-source';src.mkdir();(src/'file').write_bytes(b'negotiation')
            input={'source':str(src),'destination':str(root/'negotiation-target'),'mode':'move'}
            api('/v1/jobs',input,submission=None,expected=426)
            api('/v1/jobs',input,submission='3',expected=426)
            job=api('/v1/jobs',input)['job_id'];assert api('/v1/claim',{},worker='2')['lease'] is None
            # Moving sources are write reservations, including against read-only jobs.
            api('/v1/jobs',dict(input,destination=str(root/'second-move-target')),expected=400)
            api('/v1/jobs',dict(input,destination=str(root/'copy-target'),mode='copy'),expected=400)
            api('/v1/jobs/'+job+'/cancel',{'workers_stopped':True})
            passed.append('move submission negotiation, legacy worker exclusion and exclusive source reservations')
            # Proxy withholds one completion report after the real Worker has
            # already performed its storage operation, then the process is killed.
            for action in ('move_copy','remove_source'):
                src=root/('crash-'+action);src.mkdir();destination=root/('result-'+action)
                payload={'a':b'first','b':bytes(range(251))*40000}
                for key,data in payload.items():(src/key).write_bytes(data)
                job=json.loads(run('submit',src,destination,'--mode','move','--coordinator',base))['job_id']
                observed=threading.Event();release=threading.Event();actions={}
                class Proxy(BaseHTTPRequestHandler):
                    def log_message(self,*a):pass
                    def do_GET(self):
                        request=urllib.request.Request(base+self.path,headers={k:v for k,v in self.headers.items() if k.lower() not in ('host','connection')})
                        try:
                            with urllib.request.urlopen(request,timeout=10) as response:status=response.status;data=response.read()
                        except urllib.error.HTTPError as error:status=error.code;data=error.read()
                        self.send_response(status);self.end_headers();self.wfile.write(data)
                    def do_POST(self):
                        body=self.rfile.read(int(self.headers.get('Content-Length','0')));value=json.loads(body)
                        if self.path=='/v1/finish' and actions.get(value.get('task_id'))==action and not observed.is_set():
                            observed.set();release.wait(30)
                            try:self.send_response(503);self.end_headers()
                            except OSError:pass
                            return
                        request=urllib.request.Request(base+self.path,data=body,headers={k:v for k,v in self.headers.items() if k.lower() not in ('host','connection','content-length')})
                        try:
                            with urllib.request.urlopen(request,timeout=10) as response:status=response.status;data=response.read()
                        except urllib.error.HTTPError as error:status=error.code;data=error.read()
                        if self.path=='/v1/claim' and status==200:
                            lease=json.loads(data).get('lease')
                            if lease:actions[lease['task_id']]=lease['task']['action']
                        self.send_response(status);self.end_headers();self.wfile.write(data)
                proxy=ThreadingHTTPServer(('127.0.0.1',0),Proxy);proxy.daemon_threads=True;thread=threading.Thread(target=proxy.serve_forever,daemon=True);thread.start()
                worker=subprocess.Popen([native,'worker','--coordinator',f'http://127.0.0.1:{proxy.server_port}','--transfers','1'],env=env,stdout=log,stderr=log);processes.append(worker)
                try:
                    assert observed.wait(40),'worker did not reach injected completion boundary'
                    worker.kill();worker.wait(timeout=10);release.set()
                    if action=='move_copy':assert files(src)==payload
                    else:assert len(files(src))<len(payload)
                    stop(coord);coord=coordinator()
                    workers=[subprocess.Popen([native,'worker','--coordinator',base,'--transfers','1'],env=env,stdout=log,stderr=log) for _ in range(2)];processes.extend(workers)
                    status=json.loads(run('status',job,'--wait','--coordinator',base));assert status['state']=='succeeded',status
                    for p in workers:stop(p)
                    assert files(src)=={} and files(destination)==payload
                    with sqlite3.connect(db) as connection:
                        rows=connection.execute('SELECT action,attempts,receipt,comparison_receipt FROM tasks WHERE job_id=?',(job,)).fetchall()
                        assert len(rows)==2*len(payload) and any(attempts>1 for _,attempts,_,_ in rows)
                        assert all(receipt is not None or compared is not None for _,_,receipt,compared in rows)
                        assert all(json.loads(compared)['reason'] in ('default_time','default_hash') for _,_,_,compared in rows if compared)
                finally:release.set();stop(worker);proxy.shutdown();proxy.server_close();thread.join()
                passed.append('real worker killed before '+action+' completion; durable recovery verifies receipts after coordinator restart')
            # Source/target mutations after the copy receipt cannot authorize unlink.
            for changed in ('source','target'):
                src=root/('mutation-'+changed);src.mkdir();(src/'a').write_bytes(b'original');destination=root/('mutation-result-'+changed)
                original_stat=(src/'a').stat();job=api('/v1/jobs',{'source':str(src),'destination':str(destination),'mode':'move'})['job_id']
                lease=api('/v1/claim',{})['lease'];assert lease['task']['action']=='move_copy'
                run('copy',src,destination)
                proof={'size':8,'sha256':hashlib.sha256(b'original').hexdigest()}
                api('/v1/finish',{'task_id':lease['task_id'],'token':lease['token'],'error':None},expected=400)
                api('/v1/finish',{'task_id':lease['task_id'],'token':lease['token'],'error':None,'receipt':dict(proof,sha256='invalid')},expected=400)
                api('/v1/finish',{'task_id':lease['task_id'],'token':lease['token'],'error':None,'receipt':proof})
                path=src/'a' if changed=='source' else destination/'a';before=path.stat();path.write_bytes(b'tampered');os.utime(path,ns=(before.st_atime_ns,before.st_mtime_ns))
                worker=subprocess.Popen([native,'worker','--coordinator',base,'--transfers','1'],env=env,stdout=log,stderr=log);processes.append(worker)
                status=json.loads(run('status',job,'--wait','--coordinator',base,ok=False));assert status['state']=='failed',status;stop(worker)
                assert (src/'a').exists();path.write_bytes(b'original');os.utime(path,ns=(before.st_atime_ns,before.st_mtime_ns))
                run('retry',job,'--coordinator',base)
                worker=subprocess.Popen([native,'worker','--coordinator',base,'--transfers','1'],env=env,stdout=log,stderr=log);processes.append(worker)
                status=json.loads(run('status',job,'--wait','--coordinator',base));assert status['state']=='succeeded',status;stop(worker)
                assert not (src/'a').exists() and (destination/'a').read_bytes()==b'original'
                passed.append('same-size, restored-mtime '+changed+' mutation prevents source deletion; retry retains the original receipt')
            src=root/'filtered-distributed';src.mkdir();(src/'a').write_bytes(b'a');(src/'b').write_bytes(b'b')
            destination=root/'filtered-result';destination.mkdir();(destination/'extra').write_bytes(b'keep extra')
            selection=root/'selected-move-files';selection.write_text('a\n')
            submitted=json.loads(run('--atomic-scan','submit',src,destination,'--mode','move','--files-from',selection,'--coordinator',base));assert submitted['tasks']==2
            selection.write_text('b\n');stop(coord);coord=coordinator()
            workers=[subprocess.Popen([native,'worker','--coordinator',base,'--transfers','1'],env=env,stdout=log,stderr=log) for _ in range(2)];processes.extend(workers)
            status=json.loads(run('status',submitted['job_id'],'--wait','--coordinator',base));assert status['state']=='succeeded' and status['done']==2
            for p in workers:stop(p)
            assert files(src)=={'b':b'b'} and files(destination)=={'a':b'a','extra':b'keep extra'}
            passed.append('filtered distributed move freezes the selected manifest across rule-file mutation and coordinator restart')
            if args.s3:
                import boto3
                endpoint=f'http://127.0.0.1:{free_port()}'
                cloud=subprocess.Popen([os.sys.executable,'-m','moto.server','-H','127.0.0.1','-p',endpoint.rsplit(':',1)[1]],env=env,stdout=log,stderr=log);processes.append(cloud)
                s3=boto3.client('s3',endpoint_url=endpoint,region_name='us-east-1',aws_access_key_id='move-fixture-ak',aws_secret_access_key='move-fixture-sk')
                deadline=time.monotonic()+20
                while True:
                    try:s3.list_buckets();break
                    except Exception:
                        assert cloud.poll() is None and time.monotonic()<deadline,'S3 readiness';time.sleep(.05)
                s3.create_bucket(Bucket='move-source');s3.create_bucket(Bucket='move-target')
                config=root/'s3.toml';config.write_text(''.join(f'[remotes.{name}]\nkind="s3"\nbucket="move-{bucket}"\nregion="us-east-1"\nendpoint={json.dumps(endpoint)}\nallow_http=true\naccess_key_env="MOVE_AK"\nsecret_key_env="MOVE_SK"\n' for name,bucket in [('source','source'),('target','target')]))
                env.update(MOVE_AK='move-fixture-ak',MOVE_SK='move-fixture-sk')
                source=root/'s3-source';source.mkdir();(source/'large').write_bytes(bytes(range(251))*45000);(source/'zero').write_bytes(b'')
                run('--config',config,'copy',source,'source:input')
                run('--config',config,'moveto','source:input/large','target:renamed/large')
                assert s3.list_objects_v2(Bucket='move-source',Prefix='input/large')['KeyCount']==0
                assert s3.get_object(Bucket='move-target',Key='renamed/large')['Body'].read()==(source/'large').read_bytes()
                passed.append('native S3 cross-bucket moveto publishes and verifies multipart content before source deletion')
                # Restart the same durable coordinator with the cloud configuration.
                # Its previous successful jobs are released; prior config digests
                # remain audit records and are not scheduled again.
                stop(coord);coord=coordinator(config)
                job=json.loads(run('submit','source:input/','target:distributed','--mode','move','--coordinator',base))['job_id']
                workers=[subprocess.Popen([native,'--config',str(config),'worker','--coordinator',base,'--transfers','1'],env=env,stdout=log,stderr=log) for _ in range(2)];processes.extend(workers)
                status=json.loads(run('status',job,'--wait','--coordinator',base));assert status['state']=='succeeded',status
                for p in workers:stop(p)
                assert s3.list_objects_v2(Bucket='move-source',Prefix='input/')['KeyCount']==0 and s3.get_object(Bucket='move-target',Key='distributed/zero')['Body'].read()==b''
                passed.append('native S3 distributed move uses separate durable copy and source-removal phases')
        finally:
            for p in reversed(processes):stop(p)
            log.close()
    print(json.dumps({'passed':passed,'reference':'rclone v1.76.0','scope':'selected file-state parity and receipt-backed native/distributed move recovery; not directory metadata, empty-directory cleanup or server-side rename parity'},ensure_ascii=False,indent=2))


if __name__=='__main__':main()
