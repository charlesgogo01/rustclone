#!/usr/bin/env python3
"""Transfer-policy parity with pinned Rclone and durable process fault checks."""
import argparse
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


def port():
    with socket.socket() as s:s.bind(('127.0.0.1',0));return s.getsockname()[1]


def stop(p):
    if p.poll() is None:
        p.terminate()
        try:p.wait(timeout=5)
        except subprocess.TimeoutExpired:p.kill();p.wait()


def wait_scanned(fetch, job):
    """Restart tests require a complete source membership, not merely submit ACK."""
    deadline=time.monotonic()+60
    while True:
        status=fetch('/v1/jobs/'+job)
        assert not status.get('scan_error'),status
        if not status.get('scanning',False):return status
        assert time.monotonic()<deadline,status
        time.sleep(.02)


def tree(root):return {str(p.relative_to(root)):hashlib.sha256(p.read_bytes()).hexdigest() for p in root.rglob('*') if p.is_file()}


def main():
    parser=argparse.ArgumentParser();parser.add_argument('--binary',required=True);parser.add_argument('--rclone',required=True);parser.add_argument('--previous-binary');parser.add_argument('--s3',action='store_true');args=parser.parse_args()
    native=str(Path(args.binary).resolve());reference=str(Path(args.rclone).resolve());previous=str(Path(args.previous_binary).resolve()) if args.previous_binary else None
    if previous:assert subprocess.check_output([previous,'--version'],text=True).strip()=='rustclone 0.14.0'
    passed=[];not_run=[];processes=[];servers=[]
    env={k:v for k,v in os.environ.items() if not k.startswith(('RCLONE_','AWS_'))};env.update(RUSTCLONE_CLUSTER_TOKEN='transfer-policy-fixture-token',RUSTCLONE_RCLONE_BIN='/must-not-run-rclone')
    flags=[['--ignore-existing'],['--ignore-times'],['-I'],['--size-only'],['--ignore-existing','--ignore-times'],['--ignore-existing','--size-only'],['--ignore-times','--size-only'],['--ignore-existing','--ignore-times','--size-only'],['--size-only=false'],['--ignore-existing=false'],['--size-only','--size-only=false'],['--size-only=1']]
    with tempfile.TemporaryDirectory(prefix='comparison-e2e-') as temporary:
        root=Path(temporary);log=(root/'processes.log').open('w');default=root/'empty.conf';default.write_text('')
        def run(*argv,binary=native,config=default,ok=True,extra_env=None):
            result=subprocess.run([binary,'--config',str(config),*map(str,argv)],env=env if extra_env is None else dict(env,**extra_env),capture_output=True,timeout=180)
            assert (result.returncode==0)==ok,(argv,result.returncode,result.stderr.decode(errors='replace'),(root/'processes.log').read_text()[-1800:]);return result.stdout
        try:
            for mode in ('copy','move','sync','check'):
                for selected in flags:
                    results=[]
                    for binary,label in [(native,'rust'),(reference,'go')]:
                        case=root/f'dir-{len(passed)}-{label}';src=case/'src';dst=case/'dst';src.mkdir(parents=True);dst.mkdir()
                        source={'same':b'same','diff-data':b'good',' dir /中文 %2F #; ':b''}
                        dest={'same':b'same','diff-data':b'evil',' dir /中文 %2F #; ':b''}
                        if mode!='check':source.update({'different-size':b'long source','new':b'new'});dest.update({'different-size':b'x','extra':b'extra'})
                        for parent,objects in [(src,source),(dst,dest)]:
                            for name,data in objects.items():p=parent/name;p.parent.mkdir(parents=True,exist_ok=True);p.write_bytes(data);os.utime(p,(1700000100,1700000100 if parent==src else 1700000000))
                        p=subprocess.run([binary,'--config',str(default),mode,str(src),str(dst),*selected],env=env,capture_output=True,timeout=120)
                        results.append((p.returncode==0,tree(src),tree(dst)))
                    assert results[0]==results[1],(mode,selected,results)
                    passed.append('directory '+mode+' '+' '.join(selected))
            for mode in ('copyto','moveto','check'):
                for state in ('same','different','absent'):
                    for selected in flags:
                        results=[]
                        for binary,label in [(native,'rust'),(reference,'go')]:
                            case=root/f'file-{len(passed)}-{label}';case.mkdir();src=case/'source';dst=case/'renamed';src.write_bytes(b'good');os.utime(src,(1700000100,1700000100))
                            if state!='absent':dst.write_bytes(b'good' if state=='same' else b'evil');os.utime(dst,(1700000000,1700000000))
                            p=subprocess.run([binary,'--config',str(default),mode,str(src),str(dst),*selected],env=env,capture_output=True,timeout=120)
                            results.append((p.returncode==0,src.exists(),dst.read_bytes() if dst.exists() else None))
                            if '--ignore-times' in selected or '-I' in selected:
                                if not '--ignore-existing' in selected and mode!='check' and state=='same':assert dst.stat().st_mtime!=1700000000,(label,'identical file was not rewritten')
                        assert results[0]==results[1],(mode,state,selected,results)
                        passed.append('single file '+mode+' '+state+' '+' '.join(selected))
            # Native flags are applied after filtering and participate in dry-run without writes.
            src=root/'filter-source';src.mkdir();(src/'keep.txt').write_bytes(b'good');(src/'leave.bin').write_bytes(b'new')
            dest=root/'filter-target';dest.mkdir();(dest/'keep.txt').write_bytes(b'evil');(dest/'leave.bin').write_bytes(b'old');(dest/'extra').write_bytes(b'extra')
            before=tree(dest);plan=json.loads(run('sync',src,dest,'--size-only','--dry-run'));assert tree(dest)==before and plan['transfer']=={'size_only':True}
            run('sync',src,dest,'--size-only','--include','*.txt');assert (dest/'keep.txt').read_bytes()==b'evil' and (dest/'leave.bin').read_bytes()==b'old'
            run('sync',src,dest,'--size-only','--include','*.txt','--delete-excluded');assert not (dest/'leave.bin').exists() and not (dest/'extra').exists()
            passed.append('transfer selection composes with dry-run, filters and delete-excluded without weakening the delete-after barrier')
            # Original crypt profiles exercise both worker features together later.
            hidden=subprocess.check_output([reference,'obscure','comparison-fixture-crypt-password'],env=env).decode().strip()
            crypt=root/'crypt.conf';crypt.write_text(f'[vault]\ntype=crypt\nremote={root/"encrypted"}\npassword={hidden}\n')
            for selected in [['--size-only'],['--ignore-existing'],['--ignore-times']]:
                source=root/('crypt-source-'+str(len(passed)));source.write_bytes(b'good')
                run('copyto',source,'vault:file',config=crypt);source.write_bytes(b'evil')
                run('moveto',source,'vault:file',*selected,config=crypt)
                expected=b'good' if selected!=['--ignore-times'] else b'evil'
                assert run('cat','vault:file',config=crypt)==expected
                assert source.exists()==(selected==['--ignore-existing'])
                passed.append('native crypt moveto '+' '.join(selected)+' preserves the explicit weak/strong selection semantics')
            # Bridge metadata-only planning must not turn into default checksum comparison.
            legacy=root/'legacy.conf';legacy.write_text('[disk]\ntype=local\n');mixed=root/'mixed.toml';mixed.write_text(f'rclone_config={json.dumps(str(legacy))}\n[bridges.legacy]\npath={json.dumps("disk:"+str(root/"bridge-target"))}\n')
            bridge=root/'bridge-target';bridge.mkdir();bridge_src=root/'bridge-source';(bridge_src/'nested').mkdir(parents=True);(bridge/'nested').mkdir()
            (bridge_src/'nested/file').write_bytes(b'good');(bridge/'nested/file').write_bytes(b'evil')
            run('move',bridge_src,'legacy:','--size-only',config=mixed,extra_env={'RUSTCLONE_RCLONE_BIN':reference});assert not (bridge_src/'nested/file').exists() and (bridge/'nested/file').read_bytes()==b'evil'
            (bridge_src/'nested/file').write_bytes(b'good')
            run('move',bridge_src,'legacy:','--ignore-existing',config=mixed,extra_env={'RUSTCLONE_RCLONE_BIN':reference});assert (bridge_src/'nested/file').exists()
            passed.append('explicit migration bridge preserves nested size-only move proofs and ignore-existing retention without hash-based listing')
            coord_port=port();url=f'http://127.0.0.1:{coord_port}';db=root/'queue.db'
            def coordinator(config=default,binary=native,database=db):
                p=subprocess.Popen([binary,'--config',str(config),'serve','--listen',f'127.0.0.1:{coord_port}','--db',str(database),'--lease-seconds','1'],env=env,stdout=log,stderr=log);processes.append(p)
                end=time.monotonic()+20
                while True:
                    try:urllib.request.urlopen(url+'/v1/jobs/missing',timeout=.2)
                    except urllib.error.HTTPError as e:
                        if e.code==401:return p
                    except OSError:pass
                    assert p.poll() is None and time.monotonic()<end,'coordinator readiness';time.sleep(.05)
            def worker(config=default,binary=native,coordinator_url=url,idle=False):
                argv=[binary,'--config',str(config),'worker','--coordinator',coordinator_url,'--transfers','2']
                if idle:argv+=['--idle-exit-seconds','1']
                p=subprocess.Popen(argv,env=env,stdout=log,stderr=log);processes.append(p);return p
            def rpc(path,data=None,headers=None):
                req=urllib.request.Request(url+path,data=json.dumps(data).encode() if data is not None else None,headers={'Authorization':'Bearer '+env['RUSTCLONE_CLUSTER_TOKEN'],'Content-Type':'application/json',**(headers or {})})
                return json.load(urllib.request.urlopen(req,timeout=20))
            if previous:
                old_db=root/'old.db';old=coordinator(binary=previous,database=old_db)
                run('submit',src,root/'old-must-not-write','--size-only','--coordinator',url,ok=False)
                with sqlite3.connect(old_db) as c:assert c.execute('SELECT COUNT(*) FROM jobs').fetchone()[0]==0
                stop(old);passed.append('actual v0.14 coordinator cannot queue flagged submissions without protocol 7')
            else:not_run.append('actual v0.14 coordinator and Worker')
            coord=coordinator();local_dst=root/'distributed';local_dst.mkdir();(local_dst/'keep.txt').write_bytes(b'evil');(local_dst/'leave.bin').write_bytes(b'old')
            job=json.loads(run('submit',src,local_dst,'--mode','move','--size-only','--coordinator',url))['job_id']
            assert rpc('/v1/claim',{}, {'X-Rustclone-Protocol':'4','X-Rustclone-Crypt':'1'})['lease'] is None
            if previous:
                old_worker=worker(binary=previous,idle=True);assert old_worker.wait(timeout=10)==0
                passed.append('actual v0.14 Worker exits idle rather than leasing flagged tasks')
            with sqlite3.connect(db) as c:assert c.execute('SELECT SUM(attempts) FROM tasks WHERE job_id=?',(job,)).fetchone()[0]==0
            wait_scanned(rpc,job)
            stop(coord);coord=coordinator();workers=[worker(),worker()]
            status=json.loads(run('status',job,'--wait','--coordinator',url));assert status['state']=='succeeded' and status['skipped']==2,status
            assert not list(src.iterdir()) and (local_dst/'keep.txt').read_bytes()==b'evil' and (local_dst/'leave.bin').read_bytes()==b'old'
            passed.append('frozen size-only move policy survives coordinator restart and two Workers with default command-line policy')
            for p in workers:stop(p)
            stop(coord);coord=coordinator(config=crypt)
            crypto_source=root/'crypto-distributed';crypto_source.mkdir();(crypto_source/'file').write_bytes(b'new!')
            job=json.loads(run('submit',crypto_source,'vault:','--mode','move','--ignore-existing','--coordinator',url,config=crypt))['job_id']
            workers=[worker(config=crypt),worker(config=crypt)]
            status=json.loads(run('status',job,'--wait','--coordinator',url));assert status['state']=='succeeded' and status['skipped']==1 and (crypto_source/'file').exists(),status
            passed.append('combined crypt and transfer capabilities preserve skipped encrypted move sources')
            for p in workers:stop(p)
            stop(coord)
            if args.s3:
                import boto3
                from botocore.config import Config as BotoConfig
                moto_port=port();moto_url=f'http://127.0.0.1:{moto_port}';gateway_port=port();endpoint=f'http://127.0.0.1:{gateway_port}'
                moto=subprocess.Popen([sys.executable,'-m','moto.server','-H','127.0.0.1','-p',str(moto_port)],env=env,stdout=log,stderr=log);processes.append(moto)
                s3=boto3.client('s3',endpoint_url=moto_url,aws_access_key_id='fixture',aws_secret_access_key='fixture-secret',region_name='us-east-1',config=BotoConfig(s3={'addressing_style':'path'}));end=time.monotonic()+30
                while True:
                    try:s3.create_bucket(Bucket='comparison-fixture');break
                    except Exception:assert moto.poll() is None and time.monotonic()<end;time.sleep(.05)
                gate={'deny':True,'reads':0,'creates':0,'parts':0}
                class S3Gateway(BaseHTTPRequestHandler):
                    def log_message(self,*args):pass
                    def handle_request(self):
                        parsed=urllib.parse.urlsplit(self.path);query=urllib.parse.parse_qs(parsed.query,keep_blank_values=True)
                        data_read=self.command=='GET' and len(parsed.path.strip('/').split('/'))>1 and not any(k in query for k in ('list-type','prefix','uploads','uploadId'))
                        if data_read:
                            gate['reads']+=1
                            if gate['deny']:self.send_response(403);self.send_header('Content-Length','0');self.end_headers();return
                        if self.command=='POST' and 'uploads' in query:gate['creates']+=1
                        if self.command=='PUT' and 'partNumber' in query:gate['parts']+=1
                        if self.headers.get('Transfer-Encoding','').lower()=='chunked':
                            chunks=[]
                            while True:
                                n=int(self.rfile.readline().split(b';')[0],16)
                                if n==0:
                                    while self.rfile.readline() not in (b'\r\n',b'\n',b''):pass
                                    break
                                chunks.append(self.rfile.read(n));assert self.rfile.read(2)==b'\r\n'
                            body=b''.join(chunks)
                        else:body=self.rfile.read(int(self.headers.get('Content-Length','0')))
                        headers={k:v for k,v in self.headers.items() if k.lower() not in ('host','connection','transfer-encoding','content-length')}
                        request=urllib.request.Request(moto_url+self.path,data=body if self.command in ('PUT','POST','PATCH') else None,headers=headers,method=self.command)
                        try:r=urllib.request.urlopen(request,timeout=60)
                        except urllib.error.HTTPError as e:r=e
                        data=r.read();self.send_response(r.status)
                        for k,v in r.headers.items():
                            if k.lower() not in ('server','date','connection','transfer-encoding','content-length'):self.send_header(k,v)
                        self.send_header('Content-Length',r.headers.get('Content-Length','0') if self.command=='HEAD' else str(len(data)));self.end_headers()
                        if self.command!='HEAD':
                            try:self.wfile.write(data)
                            except (BrokenPipeError,ConnectionResetError):pass
                    do_GET=do_HEAD=do_POST=do_PUT=do_DELETE=do_PATCH=handle_request
                httpd=ThreadingHTTPServer(('127.0.0.1',gateway_port),S3Gateway);threading.Thread(target=httpd.serve_forever,daemon=True).start();servers.append(httpd)
                cloud=root/'s3.conf';cloud.write_text(f'[cloud]\ntype=s3\nprovider=Other\nregion=us-east-1\nendpoint={endpoint}\naccess_key_id=fixture\nsecret_access_key=fixture-secret\nno_check_bucket=true\nencoding=None\n')
                large=b'a'*(17*1024*1024+11);different=b'b'*len(large)
                def seed(prefix,source=b'good',dest=b'evil'):
                    s3.put_object(Bucket='comparison-fixture',Key=prefix+'/source/file',Body=source);s3.put_object(Bucket='comparison-fixture',Key=prefix+'/target/file',Body=dest)
                for mode,selection in [('copy','--ignore-existing'),('copy','--size-only'),('move','--ignore-existing'),('move','--size-only'),('check','--size-only')]:
                    prefix='metadata-'+str(len(passed));seed(prefix);before=gate['reads']
                    run(mode,f'cloud:comparison-fixture/{prefix}/source/',f'cloud:comparison-fixture/{prefix}/target/',selection,config=cloud)
                    assert gate['reads']==before,'a metadata-only policy attempted an object data GET'
                    assert s3.get_object(Bucket='comparison-fixture',Key=prefix+'/target/file')['Body'].read()==b'evil'
                    passed.append('independent S3 rejects object data GETs while '+mode+' '+selection+' succeeds using metadata only')
                prefix='durable-size';seed(prefix,large,different);coord=coordinator(config=cloud)
                job=json.loads(run('submit',f'cloud:comparison-fixture/{prefix}/source/',f'cloud:comparison-fixture/{prefix}/target/','--mode','move','--size-only','--coordinator',url,config=cloud))['job_id']
                committed=threading.Event();release=threading.Event()
                class FinishGate(BaseHTTPRequestHandler):
                    def log_message(self,*args):pass
                    def forward(self):
                        body=self.rfile.read(int(self.headers.get('Content-Length','0')));headers={k:v for k,v in self.headers.items() if k.lower() not in ('host','connection','content-length')}
                        req=urllib.request.Request(url+self.path,data=body if self.command=='POST' else None,headers=headers,method=self.command)
                        try:r=urllib.request.urlopen(req,timeout=20)
                        except urllib.error.HTTPError as e:r=e
                        data=r.read()
                        if self.path=='/v1/finish' and json.loads(body).get('comparison_receipt') and r.status==200:committed.set();release.wait(30)
                        self.send_response(r.status);self.send_header('Content-Length',str(len(data)));self.end_headers()
                        try:self.wfile.write(data)
                        except (BrokenPipeError,ConnectionResetError):pass
                    do_GET=do_POST=forward
                finish_port=port();finish_server=ThreadingHTTPServer(('127.0.0.1',finish_port),FinishGate);threading.Thread(target=finish_server.serve_forever,daemon=True).start();servers.append(finish_server)
                w=worker(config=cloud,coordinator_url=f'http://127.0.0.1:{finish_port}');assert committed.wait(25),'comparison completion was not committed';w.kill();w.wait();release.set();stop(coord)
                with sqlite3.connect(db) as c:
                    proof=c.execute('SELECT receipt,comparison_receipt FROM tasks WHERE job_id=? AND action=?',(job,'move_copy')).fetchone();assert proof[0] is None and json.loads(proof[1])['destination']['size']==len(large)
                    assert c.execute('SELECT COUNT(*) FROM tasks WHERE job_id=? AND action=?',(job,'remove_source')).fetchone()[0]==1
                coord=coordinator(config=cloud);workers=[worker(config=cloud),worker(config=cloud)]
                status=json.loads(run('status',job,'--wait','--coordinator',url,config=cloud));assert status['state']=='succeeded' and status['skipped']==1,status
                assert s3.list_objects_v2(Bucket='comparison-fixture',Prefix=prefix+'/source/').get('KeyCount')==0
                assert s3.get_object(Bucket='comparison-fixture',Key=prefix+'/target/file')['Body'].read()==different and gate['reads']==0
                passed.append('committed size-only move proof survives lost finish response, killed Worker and coordinator restart; two Workers remove only the source with zero object GETs')
                for w in workers:stop(w)
                prefix='discard';seed(prefix,large,different)
                job=json.loads(run('submit',f'cloud:comparison-fixture/{prefix}/source/',f'cloud:comparison-fixture/{prefix}/target/','--size-only','--coordinator',url,config=cloud))['job_id']
                wait_scanned(rpc,job)
                lease=rpc('/v1/claim',{}, {'X-Rustclone-Protocol':'4','X-Rustclone-Transfer':'1'})['lease'];assert lease and lease['job_id']==job
                upload=s3.create_multipart_upload(Bucket='comparison-fixture',Key=prefix+'/target/file')['UploadId']
                rpc('/v1/upload',{'task_id':lease['task_id'],'token':lease['token'],'command':{'operation':'begin','upload_id':upload,'part_size':8*1024*1024}}, {'X-Rustclone-Protocol':'4'})
                workers=[worker(config=cloud),worker(config=cloud)];status=json.loads(run('status',job,'--wait','--coordinator',url,config=cloud));assert status['state']=='succeeded' and status['skipped']==1,status
                assert not s3.list_multipart_uploads(Bucket='comparison-fixture').get('Uploads') and gate['reads']==0
                passed.append('metadata-only skip safely aborts and clears a persisted incomplete multipart session after lease expiry without reading or overwriting target data')
                for w in workers:stop(w)
                gate['deny']=False;prefix='force';seed(prefix,large,large);before=(gate['creates'],gate['parts'])
                job=json.loads(run('submit',f'cloud:comparison-fixture/{prefix}/source/',f'cloud:comparison-fixture/{prefix}/target/','--ignore-times','--coordinator',url,config=cloud))['job_id'];workers=[worker(config=cloud),worker(config=cloud)]
                status=json.loads(run('status',job,'--wait','--coordinator',url,config=cloud));assert status['state']=='succeeded',status
                assert gate['creates']>before[0] and gate['parts']>=before[1]+3 and s3.get_object(Bucket='comparison-fixture',Key=prefix+'/target/file')['Body'].read()==large
                passed.append('ignore-times forces fresh native S3 multipart writes for identical large targets instead of taking the previous checksum shortcut')
            else:not_run.append('independent S3 metadata-only and multipart journal tests')
        finally:
            for process in reversed(processes):stop(process)
            for server in reversed(servers):server.shutdown();server.server_close()
            log.close()
    print(json.dumps({'passed':passed,'reference':'rclone v1.76.0','previous_binary_sha256':hashlib.sha256(Path(previous).read_bytes()).hexdigest() if previous else None,'not_run':not_run,'scope':'explicit ignore-existing/ignore-times/size-only policies, size-only check, durable move comparison records, independent loopback processes; default checksum comparison and complete timestamp/metadata parity remain separate gaps'},ensure_ascii=False,indent=2))


if __name__=='__main__':main()
