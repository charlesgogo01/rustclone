#!/usr/bin/env python3
"""Durable S3 multipart recovery using Moto, gated HTTP and actual Worker kills."""
import argparse
from collections import Counter
import hashlib
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
import json
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request


def stop(p,kill=False):
    if p.poll() is None:
        p.kill() if kill else p.terminate()
        try:p.wait(timeout=5)
        except subprocess.TimeoutExpired:p.kill();p.wait()


def port():
    with socket.socket() as s:s.bind(('127.0.0.1',0));return s.getsockname()[1]


def wait(fn,timeout=40):
    end=time.monotonic()+timeout
    while time.monotonic()<end:
        result=fn()
        if result:return result
        time.sleep(.05)
    raise AssertionError('timed out waiting for fixture condition')


def main():
    parser=argparse.ArgumentParser();parser.add_argument('--binary',required=True);parser.add_argument('--previous-binary');parser.add_argument('--first-case-only',action='store_true');args=parser.parse_args();native=str(Path(args.binary).resolve());previous=str(Path(args.previous_binary).resolve()) if args.previous_binary else None
    if previous:assert subprocess.check_output([previous,'--version'],text=True).strip()=='rustclone 0.10.0'
    import boto3
    from botocore.config import Config as BotoConfig
    passed=[];processes=[];gates=[]
    with tempfile.TemporaryDirectory(prefix='resume-e2e-') as temporary:
        root=Path(temporary);log=(root/'processes.log').open('w');moto_port=port();moto_url=f'http://127.0.0.1:{moto_port}'
        env={k:v for k,v in os.environ.items() if not k.startswith(('RCLONE_','AWS_'))};env.update(RUSTCLONE_CLUSTER_TOKEN='resume-fixture-cluster-token',FIXTURE_AK='fixture-ak',FIXTURE_SK='fixture-secret',RUSTCLONE_RCLONE_BIN=str(root/'must-not-run-rclone'))
        moto=subprocess.Popen([sys.executable,'-m','moto.server','-H','127.0.0.1','-p',str(moto_port)],env=env,stdout=log,stderr=log);processes.append(moto)
        s3=boto3.client('s3',endpoint_url=moto_url,aws_access_key_id='fixture-ak',aws_secret_access_key='fixture-secret',region_name='us-east-1',config=BotoConfig(s3={'addressing_style':'path'}))
        deadline=time.monotonic()+30
        while True:
            try:s3.create_bucket(Bucket='resume-fixture');break
            except Exception:assert moto.poll() is None and time.monotonic()<deadline;time.sleep(.05)
        lock=threading.Lock();events=[];active_gate=[None];removed_uploads=set()
        class Proxy(BaseHTTPRequestHandler):
            def log_message(self,*args):pass
            def handle_request(self):
                parsed=urllib.parse.urlsplit(self.path);query=urllib.parse.parse_qs(parsed.query,keep_blank_values=True);key=urllib.parse.unquote(parsed.path).split('/',2)[-1];number=int(query['partNumber'][0]) if 'partNumber' in query else None
                operation='part' if number is not None else 'create' if 'uploads' in query else 'complete' if self.command=='POST' and 'uploadId' in query else self.command
                if self.headers.get('Transfer-Encoding','').lower()=='chunked':
                    chunks=[]
                    while True:
                        size=int(self.rfile.readline().split(b';',1)[0],16)
                        if size==0:
                            while self.rfile.readline() not in (b'\r\n',b'\n',b''):pass
                            break
                        chunks.append(self.rfile.read(size));assert self.rfile.read(2)==b'\r\n'
                    data=b''.join(chunks)
                else:data=self.rfile.read(int(self.headers.get('Content-Length','0')))
                with lock:
                    gate=active_gate[0]
                    selected=gate is not None and not gate['used'] and gate['key']==key and gate['operation']==operation and (gate['number'] is None or gate['number']==number)
                    if selected:gate['used']=True
                if selected and not gate['after']:
                    gate['reached'].set();gate['release'].wait(60)
                    self.send_response(503);self.end_headers();return
                # Moto 5.2.5 raises KeyError/500 for UploadPart after an
                # upload is aborted. Supply the documented S3 NoSuchUpload/404
                # only for IDs independently removed by this test's Boto3 call.
                with lock:removed=query.get('uploadId',[None])[0] in removed_uploads
                if operation=='part' and removed:
                    body=b'<Error><Code>NoSuchUpload</Code><Message>Upload does not exist</Message></Error>'
                    with lock:events.append({'key':key,'operation':operation,'part':number,'upload_id':query['uploadId'][0],'status':404})
                    self.send_response(404);self.send_header('Content-Type','application/xml');self.send_header('Content-Length',str(len(body)));self.end_headers();self.wfile.write(body);return
                headers={k:v for k,v in self.headers.items() if k.lower() not in ('connection','transfer-encoding','expect')}
                if self.command in ('PUT','POST'):
                    headers['Content-Length']=str(len(data))
                    # urllib otherwise inserts form encoding and Flask consumes
                    # the raw S3 body as a form before Moto can read it.
                    if data and not self.headers.get('Content-Type'):headers['Content-Type']='application/octet-stream'
                request=urllib.request.Request(moto_url+self.path,data=data if self.command in ('PUT','POST') else None,headers=headers,method=self.command)
                try:
                    response=urllib.request.urlopen(request,timeout=30);body=response.read();status=response.status;response_headers=response.headers
                except urllib.error.HTTPError as error:body=error.read();status=error.code;response_headers=error.headers
                with lock:events.append({'key':key,'operation':operation,'part':number,'upload_id':query.get('uploadId',[None])[0],'status':status})
                if selected and gate['after']:gate['reached'].set();gate['release'].wait(60)
                try:
                    self.send_response(status)
                    for k,v in response_headers.items():
                        if k.lower() not in ('transfer-encoding','connection','content-length','server','date'):self.send_header(k,v)
                    self.send_header('Content-Length',str(len(body)));self.end_headers()
                    if self.command!='HEAD':self.wfile.write(body)
                except (BrokenPipeError,ConnectionResetError):pass
            do_GET=do_HEAD=do_PUT=do_POST=do_DELETE=handle_request
        proxy=ThreadingHTTPServer(('127.0.0.1',0),Proxy);proxy.daemon_threads=True;thread=threading.Thread(target=proxy.serve_forever,daemon=True);thread.start()
        config=root/'config.toml';config.write_text(f'''[remotes.blob]
kind="s3"
bucket="resume-fixture"
region="us-east-1"
endpoint="http://127.0.0.1:{proxy.server_port}"
allow_http=true
access_key_env="FIXTURE_AK"
secret_key_env="FIXTURE_SK"
''')
        base=f'http://127.0.0.1:{port()}';db=root/'queue.db'
        def run(*argv,binary=native,ok=True):
            p=subprocess.run([binary,'--config',str(config),*map(str,argv)],env=env,capture_output=True,timeout=120);assert (p.returncode==0)==ok,(argv,p.stderr.decode(errors='replace'),(root/'processes.log').read_text()[-5000:]);return p.stdout
        def api(path,body=None,protocol='4',ok=True):
            request=urllib.request.Request(base+path,data=json.dumps(body).encode() if body is not None else None,headers={'Authorization':'Bearer '+env['RUSTCLONE_CLUSTER_TOKEN'],'Content-Type':'application/json','X-Rustclone-Protocol':protocol})
            try:r=json.load(urllib.request.urlopen(request,timeout=10));assert ok;return r
            except urllib.error.HTTPError as e:assert not ok;return e.code
        def coordinator(binary=native):
            p=subprocess.Popen([binary,'--config',str(config),'serve','--listen',base[7:],'--db',str(db),'--lease-seconds','2','--max-attempts','4'],env=env,stdout=log,stderr=log);processes.append(p)
            def ready():
                try:return api('/v1/capabilities')
                except OSError:return False
            wait(ready);return p
        def worker(binary=native,idle=None):
            argv=[binary,'--config',str(config),'worker','--coordinator',base,'--transfers','1']
            if idle is not None:argv+=['--idle-exit-seconds',str(idle)]
            p=subprocess.Popen(argv,env=env,stdout=log,stderr=log);processes.append(p);return p
        content=bytes(range(251))*85000;filename=' large %2F & #; '
        def prepare(name,operation='part',number=2,after=False,mode='copy'):
            directory=root/name;directory.mkdir();(directory/filename).write_bytes(content);key=f'cases/{name}/{filename}'
            s3.put_object(Bucket='resume-fixture',Key=key,Body=b'old target must remain until complete')
            gate={'key':key,'operation':operation,'number':number,'after':after,'used':False,'reached':threading.Event(),'release':threading.Event()};gates.append(gate)
            with lock:active_gate[0]=gate
            job=json.loads(run('submit',directory,f'blob:cases/{name}','--mode',mode,'--coordinator',base))['job_id'];w=worker();assert gate['reached'].wait(40),(root/'processes.log').read_text()
            return directory,key,job,w,gate
        def rows(job):
            with sqlite3.connect(db) as c:
                row=c.execute('SELECT t.id,t.token,u.upload_id,(SELECT count(*) FROM upload_parts p WHERE p.task_id=t.id) FROM tasks t LEFT JOIN uploads u ON u.task_id=t.id WHERE t.job_id=? AND t.action IN (\'copy\',\'move_copy\')',(job,)).fetchone();return row
        def cloud(key):return s3.get_object(Bucket='resume-fixture',Key=key)['Body'].read()
        def complete(job,key,w):
            status=json.loads(run('status',job,'--wait','--coordinator',base));assert status['state']=='succeeded',status;stop(w);assert cloud(key)==content
            with sqlite3.connect(db) as c:assert c.execute('select count(*) from uploads u join tasks t on u.task_id=t.id where t.job_id=?',(job,)).fetchone()[0]==0
        try:
            coord=coordinator();assert api('/v1/capabilities')['resumable_worker_protocol']==4
            directory,key,job,w,gate=prepare('reclaim');old=wait(lambda:rows(job) if rows(job)[3]==1 else None);upload_id=old[2]
            listed=s3.list_parts(Bucket='resume-fixture',Key=key,UploadId=upload_id)['Parts'];assert len(listed)==1 and cloud(key)!=content;assert listed[0]['Size']==8*1024*1024,('proxy must forward raw part bytes',listed[0]['Size'])
            stop(w,True);gate['release'].set();stop(coord);coord=coordinator();assert rows(job)[2:]==old[2:]
            time.sleep(2.2)
            assert api('/v1/claim',{},protocol='3')['lease'] is None
            assert api('/v1/upload',{'task_id':old[0],'token':old[1],'command':{'operation':'reset','upload_id':upload_id}},ok=False)==400
            if previous:
                legacy=worker(previous,idle=1);legacy.wait(timeout=30);assert legacy.returncode==0,(root/'processes.log').read_text();assert rows(job)[2:]==old[2:]
            w=worker();complete(job,key,w)
            with lock:selected=[e for e in events if e['key']==key];parts=Counter(e['part'] for e in selected if e['operation']=='part' and e['status']==200)
            assert parts[1]==1 and len({e['upload_id'] for e in selected if e['operation']=='part'})==1
            passed.append('Worker kill and coordinator restart reuse the durable upload ID; acknowledged first part is never re-uploaded and final raw-name bytes match independent S3 reads')
            passed.append('expired lease cannot mutate multipart state, protocol 3 cannot reclaim it, and optional actual v0.10 Worker leaves it untouched')
            if args.first_case_only:
                print(json.dumps({'passed':passed},indent=2));return
            directory,key,job,w,gate=prepare('lost-part-ack',number=1,after=True);assert rows(job)[3]==0;upload_id=rows(job)[2];stop(w,True);gate['release'].set();time.sleep(2.2);w=worker();complete(job,key,w)
            with lock:parts=Counter(e['part'] for e in events if e['key']==key and e['operation']=='part' and e['status']==200)
            assert parts[1]==2;passed.append('a remotely accepted part with a lost acknowledgement is safely re-uploaded at the same index')
            directory,key,job,w,gate=prepare('lost-complete',operation='complete',number=None,after=True);assert cloud(key)==content;assert rows(job)[3]==3;stop(w,True);gate['release'].set();time.sleep(2.2);w=worker();complete(job,key,w)
            with lock:assert sum(e['operation']=='create' for e in events if e['key']==key)==1
            passed.append('lost completion response is recovered by checking published SHA-256, without creating another multipart upload')
            directory,key,job,w,gate=prepare('expired-upload');upload_id=rows(job)[2];stop(w,True);gate['release'].set();s3.abort_multipart_upload(Bucket='resume-fixture',Key=key,UploadId=upload_id);removed_uploads.add(upload_id);assert upload_id not in {u['UploadId'] for u in s3.list_multipart_uploads(Bucket='resume-fixture').get('Uploads',[])};time.sleep(2.2);w=worker();complete(job,key,w)
            with lock:assert sum(e['operation']=='create' for e in events if e['key']==key)==2
            passed.append('service-side removal of an incomplete upload clears its stale checkpoint and starts a new upload on retry')
            directory,key,job,w,gate=prepare('changed-source');original=(directory/filename).stat();stop(w,True);gate['release'].set();changed=bytearray(content);changed[0]^=1;(directory/filename).write_bytes(changed);os.utime(directory/filename,ns=(original.st_atime_ns,original.st_mtime_ns));time.sleep(2.2);w=worker()
            status=json.loads(run('status',job,'--wait','--coordinator',base,ok=False));assert status['state']=='failed',status;stop(w);assert cloud(key)==b'old target must remain until complete'
            passed.append('same-size source mutation with restored mtime fails validation and preserves the existing target without completing old parts')
            directory,key,job,w,gate=prepare('move',mode='move');stop(w,True);gate['release'].set();time.sleep(2.2);w=worker();complete(job,key,w);assert not (directory/filename).exists()
            passed.append('distributed move resumes the copy phase and removes its source only after durable verified completion')
            with sqlite3.connect(db) as c:
                rows_text='\n'.join(str(row) for table in ('jobs','tasks','uploads','upload_parts') for row in c.execute('select * from '+table))
                assert env['FIXTURE_SK'] not in rows_text and env['FIXTURE_AK'] not in rows_text
            passed.append('durable multipart records contain upload/part IDs and SHA-256 values without access keys')
            if previous:
                # Current Workers negotiate protocol 3 on the previous coordinator.
                stop(coord);old_base=coordinator(previous);small=root/'old-source';small.mkdir();(small/'file').write_bytes(content)
                job=json.loads(run('submit',small,'blob:old-coordinator','--coordinator',base,binary=previous))['job_id'];w=worker();status=json.loads(run('status',job,'--wait','--coordinator',base));assert status['state']=='succeeded';stop(w);assert cloud('old-coordinator/file')==content
                passed.append('current Worker negotiates ordinary protocol 3 and copies a large file on an actual v0.10 coordinator')
        finally:
            for gate in gates:gate['release'].set()
            for p in reversed(processes):stop(p)
            proxy.shutdown();proxy.server_close();thread.join();log.close()
    print(json.dumps({'passed':passed,'service':'Moto 5.2.5 S3 with independent Boto3 reads and gated HTTP proxy','previous_binary_sha256':hashlib.sha256(Path(previous).read_bytes()).hexdigest() if previous else None,'fixture_limitations':['Moto 5.2.5 UploadPart on an aborted upload raises KeyError/500; proxy supplies AWS-documented NoSuchUpload/404 only for independently aborted IDs'],'not_run':[] if previous else ['actual previous Worker/coordinator integration'],'scope':'actual process crashes/restarts on loopback; persisted multipart upload and bandwidth reuse, not physical multi-machine or storage-side fencing'},indent=2))


if __name__=='__main__':main()
