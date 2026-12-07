#!/usr/bin/env python3
"""Pinned upstream default Equal parity and metadata-only/durable contracts."""
import argparse, base64, hashlib, json, os, sqlite3, subprocess, tempfile, threading, time, urllib.error, urllib.parse, urllib.request
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from comparison_e2e import port, stop, wait_scanned


def main():
    ap=argparse.ArgumentParser();ap.add_argument('--binary',required=True);ap.add_argument('--rclone',required=True);ap.add_argument('--previous-binary');args=ap.parse_args()
    native=str(Path(args.binary).resolve());reference=str(Path(args.rclone).resolve());previous=str(Path(args.previous_binary).resolve()) if args.previous_binary else None
    if previous:assert subprocess.check_output([previous,'--version'],text=True).strip()=='rustclone 0.22.0'
    import boto3
    from botocore.config import Config as BotoConfig
    env={k:v for k,v in os.environ.items() if not k.startswith(('RCLONE_','AWS_'))};env.update(DEFAULT_AK='fixture',DEFAULT_SK='fixture-secret',RUSTCLONE_RCLONE_BIN='/must-not-run-rclone',RUSTCLONE_CLUSTER_TOKEN='default-compare-fixture-token')
    passed=[];not_run=[];processes=[];servers=[]
    with tempfile.TemporaryDirectory(prefix='rustclone-default-') as tmp,open(Path(tmp)/'services.log','w') as log:
        root=Path(tmp);empty=root/'empty.conf';empty.write_text('')
        source_ns=1_700_000_100_123_456_789;old_ns=source_ns-100_000_000_000
        def run(*argv,binary=native,config=empty,ok=True):
            p=subprocess.run([binary,'--config',str(config),*map(str,argv)],env=env,capture_output=True,timeout=180)
            assert (p.returncode==0)==ok,(argv,p.returncode,p.stderr.decode(errors='replace'),(root/'services.log').read_text()[-2000:]);return p.stdout
        def put(path,data,ns):path.parent.mkdir(parents=True,exist_ok=True);path.write_bytes(data);os.utime(path,ns=(ns,ns))
        def snapshot(path):return None if not path.exists() else (path.read_bytes().hex(),path.stat().st_mtime_ns)
        try:
            # Nanosecond equality/window boundaries and metadata repair are compared
            # against independent upstream processes, including destructive moves.
            for mode in ['copy','copyto','move','moveto','sync']:
                for case,body,target_ns in [('same-time-different-bytes',b'evil',source_ns),('one-nanosecond-different-bytes',b'evil',source_ns-1),('same-hash-old',b'good',old_ns),('same-hash-new',b'good',source_ns+100_000_000_000),('different-hash-old',b'evil',old_ns),('different-size-same-time',b'longer',source_ns),('absent',None,None),('empty-old',b'',old_ns)]:
                    results=[]
                    for binary,label in [(native,'rust'),(reference,'go')]:
                        base=root/f'local-{len(passed)}-{label}';src=base/'src/file';dst=base/'dst/file';dst.parent.mkdir(parents=True)
                        put(src,b'' if case=='empty-old' else b'good',source_ns)
                        if body is not None:put(dst,body,target_ns)
                        if mode=='sync':put(dst.parent/'extra',b'extra',old_ns)
                        inode=dst.stat().st_ino if dst.exists() else None
                        run(mode,src if mode.endswith('to') else src.parent,dst if mode.endswith('to') else dst.parent,binary=binary)
                        if case.startswith('same-hash') and mode in ['copy','copyto','sync']:assert dst.stat().st_ino==inode,(binary,'hash equality rewrote data')
                        results.append((snapshot(src),snapshot(dst),(dst.parent/'extra').exists()))
                    assert results[0]==results[1],(mode,case,results)
                    passed.append('upstream default '+mode+' '+case+' bytes/source retention/nanosecond mtime')
            source=root/'dry-source';target=root/'dry-target';put(source,b'good',source_ns);put(target,b'evil',source_ns)
            plan=json.loads(run('copyto',source,target,'--dry-run'));assert plan['transfer']['native_default'] and target.read_bytes()==b'evil'
            for flag in ['--checksum','--size-only','--update','--ignore-times','--ignore-existing','--modify-window=1s']:
                explicit=json.loads(run('copyto',source,target,flag,'--dry-run'));assert not explicit.get('transfer',{}).get('native_default')
            passed.append('default protocol is explicit in dry-run and never mixed with explicit comparison options')
            mp,gp,cp=port(),port(),port();moto=f'http://127.0.0.1:{mp}';endpoint=f'http://127.0.0.1:{gp}';url=f'http://127.0.0.1:{cp}'
            proc=subprocess.Popen([os.sys.executable,'-m','moto.server','-H','127.0.0.1','-p',str(mp)],env=env,stdout=log,stderr=log);processes.append(proc)
            end=time.monotonic()+30
            while True:
                try:urllib.request.urlopen(moto,timeout=.2);break
                except OSError:assert proc.poll() is None and time.monotonic()<end;time.sleep(.05)
            s3=boto3.client('s3',endpoint_url=moto,region_name='us-east-1',aws_access_key_id='fixture',aws_secret_access_key='fixture-secret',config=BotoConfig(retries={'max_attempts':0}));bucket='default-fixture';s3.create_bucket(Bucket=bucket)
            gate={'deny':True,'reads':0,'copies':0,'writes':0,'heads':0}
            class Relay(BaseHTTPRequestHandler):
                def log_message(self,*args):pass
                def request(self):
                    parsed=urllib.parse.urlsplit(self.path);is_object=parsed.path.startswith('/'+bucket+'/') and len(parsed.path)>len(bucket)+2
                    if self.command=='GET' and is_object:
                        gate['reads']+=1
                        if gate['deny']:self.send_response(403);self.send_header('Content-Length','0');self.end_headers();return
                    if self.command=='HEAD':gate['heads']+=1
                    if self.command=='PUT' and self.headers.get('x-amz-copy-source'):gate['copies']+=1
                    elif self.command in ('PUT','POST') and is_object:gate['writes']+=1
                    if self.headers.get('Transfer-Encoding','').lower()=='chunked':
                        chunks=[]
                        while True:
                            size=int(self.rfile.readline().split(b';')[0],16)
                            if not size:
                                while self.rfile.readline().strip():pass
                                break
                            chunks.append(self.rfile.read(size));assert self.rfile.read(2)==b'\r\n'
                        body=b''.join(chunks)
                    else:body=self.rfile.read(int(self.headers.get('Content-Length','0')))
                    headers={k:v for k,v in self.headers.items() if k.lower() not in ('host','connection','content-length','transfer-encoding')}
                    if self.command in ('PUT','POST','PATCH') and not any(k.lower()=='content-type' for k in headers):headers['Content-Type']='application/octet-stream'
                    req=urllib.request.Request(moto+self.path,data=body if self.command in ('PUT','POST','PATCH') else None,headers=headers,method=self.command)
                    try:r=urllib.request.urlopen(req,timeout=60)
                    except urllib.error.HTTPError as e:r=e
                    data=r.read();self.send_response(r.status)
                    for k,v in r.headers.items():
                        if k.lower() not in ('server','date','connection','content-length','transfer-encoding'):self.send_header(k,v)
                    self.send_header('Content-Length',r.headers.get('Content-Length','0') if self.command=='HEAD' else str(len(data)));self.end_headers()
                    if self.command!='HEAD':
                        try:self.wfile.write(data)
                        except (BrokenPipeError,ConnectionResetError):pass
                do_GET=do_HEAD=do_PUT=do_POST=do_DELETE=do_PATCH=request
            server=ThreadingHTTPServer(('127.0.0.1',gp),Relay);servers.append(server);threading.Thread(target=server.serve_forever,daemon=True).start()
            config=root/'native.toml';config.write_text(f'[remotes.cloud]\nkind="s3"\nendpoint="{endpoint}"\nregion="us-east-1"\nbucket="{bucket}"\naccess_key_env="DEFAULT_AK"\nsecret_key_env="DEFAULT_SK"\nallow_http=true\n')
            rc=root/'rclone.conf';rc.write_text(f'[cloud]\ntype=s3\nprovider=Other\nendpoint={endpoint}\nregion=us-east-1\naccess_key_id=fixture\nsecret_access_key=fixture-secret\nforce_path_style=true\nno_check_bucket=true\nencoding=None\n')
            def remote(key,binary=native):return 'cloud:'+((bucket+'/') if binary==reference else '')+key
            def seed(key,data,ns,**kw):s3.put_object(Bucket=bucket,Key=key,Body=data,Metadata={'mtime':str(Decimal(ns)/Decimal(1_000_000_000)),'custom':'keep','md5chksum':base64.b64encode(hashlib.md5(data).digest()).decode()},ContentType='application/x-fixture',ContentLanguage='en',CacheControl='max-age=9',ContentDisposition='attachment; filename=file',**kw)
            def head(key):return s3.head_object(Bucket=bucket,Key=key)
            for mode in ['copy','copyto','move','moveto','sync']:
                for case,data,ns in [('same-time',b'evil',source_ns),('hash-repair',b'good',old_ns)]:
                    for binary,label in [(native,'rust'),(reference,'go')]:
                        prefix=f'metadata-{len(passed)}-{label}';seed(prefix+'/src/file',b'good',source_ns);seed(prefix+'/dst/file',data,ns)
                        before=dict(gate);run(mode,remote(prefix+'/src/'+('file' if mode.endswith('to') else ''),binary),remote(prefix+'/dst/'+('file' if mode.endswith('to') else ''),binary),binary=binary,config=config if binary==native else rc)
                        assert gate['reads']==before['reads'] and gate['writes']==before['writes'],(binary,mode,case,gate,before)
                        assert gate['copies']-before['copies']==(case=='hash-repair'),(binary,mode,case,gate,before)
                        metadata=head(prefix+'/dst/file');assert metadata['Metadata']['mtime']==str(Decimal(source_ns)/Decimal(1_000_000_000));assert metadata['Metadata']['custom']=='keep';assert metadata['ContentType']=='application/x-fixture',(binary,mode,case,metadata)
                        if binary==native:assert metadata['ContentLanguage']=='en' and metadata['CacheControl']=='max-age=9' and metadata['ContentDisposition']=='attachment; filename=file',metadata
                        if mode.startswith('move'):
                            try:head(prefix+'/src/file');raise AssertionError('move retained source')
                            except s3.exceptions.ClientError as e:assert e.response['ResponseMetadata']['HTTPStatusCode']==404
                    passed.append('S3 upstream default '+mode+' '+case+' succeeds with data GET/write denied and preserves metadata')
            gate['deny']=False
            for binary,label in [(native,'rust'),(reference,'go')]:
                key=f'no-hash/{label}';seed(key+'/source',b'good',source_ns)
                upload=s3.create_multipart_upload(Bucket=bucket,Key=key+'/target',Metadata={'mtime':str(Decimal(old_ns)/Decimal(1_000_000_000))})['UploadId']
                part=s3.upload_part(Bucket=bucket,Key=key+'/target',UploadId=upload,PartNumber=1,Body=b'evil')
                s3.complete_multipart_upload(Bucket=bucket,Key=key+'/target',UploadId=upload,MultipartUpload={'Parts':[{'PartNumber':1,'ETag':part['ETag']}]})
                before=dict(gate);run('copyto',remote(key+'/source',binary),remote(key+'/target',binary),binary=binary,config=config if binary==native else rc)
                assert gate['writes']+gate['copies']>before['writes']+before['copies'],(binary,gate,before)
                if binary==native:assert gate['reads']>before['reads'],(gate,before)
                assert s3.get_object(Bucket=bucket,Key=key+'/target')['Body'].read()==b'good'
            passed.append('S3 missing individual multipart MD5 with different mtime copies data instead of checksum-style size fallback; upstream parity')
            for binary,label in [(native,'rust'),(reference,'go')]:
                prefix='logical-age-'+label;seed(prefix+'/old',b'good',source_ns);seed(prefix+'/future',b'evil',int((time.time()+86400)*1_000_000_000))
                output=root/prefix;run('copy',remote(prefix+'/',binary),output,'--min-age','1d',binary=binary,config=config if binary==native else rc)
                assert sorted(p.name for p in output.iterdir())==['old'];assert (output/'old').stat().st_mtime_ns==source_ns
            passed.append('S3 default age filters use logical mtime independently of current server modification time and preserve nanoseconds on download')
            for size in [4,9*1024*1024+5,17*1024*1024+7]:
                local=root/f'upload-{size}';put(local,b'a'*size,source_ns);key=f'upload/{size}'
                run('copyto',local,remote(key),config=config);metadata=head(key);assert metadata['Metadata']['mtime']==str(Decimal(source_ns)/Decimal(1_000_000_000))
                if size>8*1024*1024:assert metadata['Metadata']['md5chksum']==base64.b64encode(hashlib.md5(local.read_bytes()).digest()).decode()
                output=root/f'download-{size}';run('copyto',remote(key),output,config=config);assert snapshot(output)==snapshot(local)
                passed.append(f'S3 native {size}-byte upload/download preserves logical nanoseconds and multipart MD5')
            gate['deny']=True
            db=root/'queue.db'
            def rpc(path,data=None,headers=None):
                req=urllib.request.Request(url+path,data=json.dumps(data).encode() if data is not None else None,headers={'Authorization':'Bearer '+env['RUSTCLONE_CLUSTER_TOKEN'],'Content-Type':'application/json',**(headers or {})});return json.load(urllib.request.urlopen(req,timeout=30))
            def coordinator(binary=native,database=db):
                p=subprocess.Popen([binary,'--config',str(config),'serve','--listen',f'127.0.0.1:{cp}','--db',str(database),'--lease-seconds','1'],env=env,stdout=log,stderr=log);processes.append(p);end=time.monotonic()+25
                while True:
                    try:rpc('/v1/capabilities');return p
                    except OSError:assert p.poll() is None and time.monotonic()<end;time.sleep(.05)
            def worker(binary=native):
                p=subprocess.Popen([binary,'--config',str(config),'worker','--coordinator',url,'--transfers','2','--idle-exit-seconds','1'],env=env,stdout=log,stderr=log);processes.append(p);return p
            coord=coordinator();assert rpc('/v1/capabilities')['default_comparison_submission_protocol']==15
            seed('durable/src/file',b'good',source_ns);seed('durable/dst/file',b'good',old_ns)
            job=json.loads(run('submit',remote('durable/src/'),remote('durable/dst/'),'--mode','move','--coordinator',url,config=config))['job_id']
            if previous:
                p=worker(previous);assert p.wait(timeout=30)==0
                assert rpc('/v1/jobs/'+job)['done']==0
                passed.append('actual v0.22 worker cannot claim default-comparison tasks')
            else:not_run.append('actual v0.22 worker/coordinator checks require --previous-binary')
            # Force a coordinator restart after publication before two worker processes run.
            wait_scanned(rpc,job)
            stop(coord);coord=coordinator();before=gate['reads'];workers=[worker(),worker()]
            run('status',job,'--coordinator',url,'--wait',config=config)
            assert gate['reads']==before;assert all(p.wait(timeout=30)==0 for p in workers)
            with sqlite3.connect(db) as con:
                rows=con.execute('SELECT body, comparison_receipt FROM tasks WHERE job_id=?',(job,)).fetchall()
                assert rows and all(json.loads(row[0])['transfer']['native_default'] for row in rows)
                assert any(row[1] and json.loads(row[1])['reason']=='default_hash' for row in rows)
            passed.append('protocol 15 move survives coordinator restart, two workers and persisted metadata-only MD5 receipt')
            # Large upload takes the durable multipart path and carries metadata at initiation.
            gate['deny']=False;large=root/'durable-large';put(large,b'z'*(17*1024*1024+9),source_ns)
            job=json.loads(run('submit',large,remote('durable-upload/file'),'--mode','copyto','--coordinator',url,config=config))['job_id'];p=worker();run('status',job,'--coordinator',url,'--wait',config=config);assert p.wait(timeout=30)==0
            metadata=head('durable-upload/file');assert metadata['Metadata']['mtime']==str(Decimal(source_ns)/Decimal(1_000_000_000));assert metadata['Metadata']['md5chksum']==base64.b64encode(hashlib.md5(large.read_bytes()).digest()).decode()
            passed.append('durable multipart upload stores logical mtime and source MD5 through coordinator/worker path')
            stop(coord)
            if previous:
                old_db=root/'old.db';coord=coordinator(previous,old_db);run('submit',source,target,'--coordinator',url,config=config,ok=False)
                with sqlite3.connect(old_db) as con:assert con.execute('SELECT COUNT(*) FROM jobs').fetchone()[0]==0
                passed.append('current client rejects actual v0.22 coordinator before default-policy publication');stop(coord)
        finally:
            for p in reversed(processes):stop(p)
            for server in servers:server.shutdown();server.server_close()
    print(json.dumps({'passed':passed,'not_run':not_run,'known_limits':['No real cloud TOS/IAM account or physical multi-host execution was used.','Explicit transfer flags use their separately versioned comparison rules.','Native S3 metadata self-copy above 5 GiB currently falls back to a data transfer.','Native SFTP shell hashes remain incomplete; crypt deliberately reports no hashes even with no_data_encryption, matching pinned upstream.']},ensure_ascii=False,indent=2))


if __name__=='__main__':main()
