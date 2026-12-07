#!/usr/bin/env python3
"""Stored S3 MD5 parity, data-read denial and durable checksum move recovery."""
import argparse,base64,hashlib,json,os,sqlite3,subprocess,sys,tempfile,threading,time,urllib.error,urllib.parse,urllib.request
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from pathlib import Path
from comparison_e2e import port,stop


def main():
    ap=argparse.ArgumentParser();ap.add_argument('--binary',required=True);ap.add_argument('--rclone',required=True);ap.add_argument('--previous-binary');args=ap.parse_args()
    native=str(Path(args.binary).resolve());reference=str(Path(args.rclone).resolve());previous=str(Path(args.previous_binary).resolve()) if args.previous_binary else None
    if previous:assert subprocess.check_output([previous,'--version'],text=True).strip()=='rustclone 0.17.0'
    import boto3
    from botocore.config import Config as BotoConfig
    passed=[];not_run=[];processes=[];servers=[];held=threading.Event();release=threading.Event()
    env={k:v for k,v in os.environ.items() if not k.startswith(('RCLONE_','AWS_'))};env.update(RUSTCLONE_RCLONE_BIN='/must-not-run-rclone',RUSTCLONE_CLUSTER_TOKEN='stored-hash-fixture-token',HASH_AK='fixture',HASH_SK='fixture-secret')
    with tempfile.TemporaryDirectory(prefix='rustclone-stored-hash-') as tmp,open(Path(tmp)/'processes.log','w') as log:
        root=Path(tmp);moto_port=port();moto_url=f'http://127.0.0.1:{moto_port}';gate_port=port();endpoint=f'http://127.0.0.1:{gate_port}';coord_port=port();url=f'http://127.0.0.1:{coord_port}';db=root/'queue.db'
        gate={'deny_get':True,'gets':0,'puts':0,'creates':0,'hold':False,'heads':{},'reject_key':None,'locked':{}}
        config=root/'native.toml';config.write_text(f'[remotes.objects]\nkind="s3"\nendpoint={json.dumps(endpoint)}\nregion="us-east-1"\nbucket="hash-fixture"\naccess_key_env="HASH_AK"\nsecret_key_env="HASH_SK"\nallow_http=true\n')
        rc=root/'rclone.conf';rc.write_text(f'[objects]\ntype=s3\nprovider=Other\nendpoint={endpoint}\nregion=us-east-1\naccess_key_id=fixture\nsecret_access_key=fixture-secret\nforce_path_style=true\nno_check_bucket=true\n')
        def run(*argv,binary=native,ok=True,settings=config):
            p=subprocess.run([binary,'--config',str(settings),*map(str,argv)],env=env,capture_output=True,timeout=180)
            assert (p.returncode==0)==ok,(argv,p.returncode,p.stderr.decode(errors='replace'),(root/'processes.log').read_text()[-1500:]);return p.stdout
        def remote(key,binary):return 'objects:'+('hash-fixture/' if binary==reference else '')+key
        def rpc(path,data=None,headers=None):
            req=urllib.request.Request(url+path,data=json.dumps(data).encode() if data is not None else None,headers={'Authorization':'Bearer '+env['RUSTCLONE_CLUSTER_TOKEN'],'Content-Type':'application/json',**(headers or {})})
            return json.load(urllib.request.urlopen(req,timeout=30))
        def coord(binary=native):
            p=subprocess.Popen([binary,'--config',str(config),'serve','--listen',f'127.0.0.1:{coord_port}','--db',str(db),'--lease-seconds','1','--max-attempts','1'],env=env,stdout=log,stderr=log);processes.append(p);end=time.monotonic()+20
            while True:
                try:urllib.request.urlopen(url+'/v1/jobs/missing',timeout=.2)
                except urllib.error.HTTPError as e:
                    if e.code==401:return p
                except OSError:pass
                assert p.poll() is None and time.monotonic()<end,'coordinator readiness';time.sleep(.05)
        def worker(binary=native,via=url,idle=False):
            argv=[binary,'--config',str(config),'worker','--coordinator',via,'--transfers','1']
            if idle:argv+=['--idle-exit-seconds','1']
            p=subprocess.Popen(argv,env=env,stdout=log,stderr=log);processes.append(p);return p
        def body(key):return s3.get_object(Bucket='hash-fixture',Key=key)['Body'].read()
        def exists(key):
            try:s3.head_object(Bucket='hash-fixture',Key=key);return True
            except s3.exceptions.ClientError as e:assert e.response['ResponseMetadata']['HTTPStatusCode']==404;return False
        def put(key,data,kind):
            meta={}
            if kind in ('metadata','single-metadata'):meta['md5chksum']=base64.b64encode(hashlib.md5(data).digest()).decode()
            elif kind=='wrong-metadata':meta['md5chksum']=base64.b64encode(hashlib.md5(b'xxxx').digest()).decode()
            elif kind=='invalid':meta['md5chksum']='not base64'
            elif kind=='short':meta['md5chksum']=base64.b64encode(b'x'*15).decode()
            if kind in ('multipart','metadata','multipart-invalid'):
                if kind=='multipart-invalid':meta['md5chksum']='not base64'
                upload=s3.create_multipart_upload(Bucket='hash-fixture',Key=key,Metadata=meta)['UploadId'];etag=s3.upload_part(Bucket='hash-fixture',Key=key,UploadId=upload,PartNumber=1,Body=data)['ETag'];s3.complete_multipart_upload(Bucket='hash-fixture',Key=key,UploadId=upload,MultipartUpload={'Parts':[{'PartNumber':1,'ETag':etag}]})
            else:s3.put_object(Bucket='hash-fixture',Key=key,Body=data,Metadata=meta)
        try:
            moto=subprocess.Popen([sys.executable,'-m','moto.server','-H','127.0.0.1','-p',str(moto_port)],env=env,stdout=log,stderr=log);processes.append(moto)
            s3=boto3.client('s3',endpoint_url=moto_url,aws_access_key_id='fixture',aws_secret_access_key='fixture-secret',region_name='us-east-1',config=BotoConfig(s3={'addressing_style':'path'}));end=time.monotonic()+30
            while True:
                try:s3.create_bucket(Bucket='hash-fixture');break
                except Exception:assert moto.poll() is None and time.monotonic()<end;time.sleep(.05)
            class Relay(BaseHTTPRequestHandler):
                def log_message(self,*args):pass
                def request(self):
                    parsed=urllib.parse.urlsplit(self.path);q=urllib.parse.parse_qs(parsed.query,keep_blank_values=True);api=parsed.path.startswith('/v1/');key=urllib.parse.unquote(parsed.path).split('/hash-fixture/',1)[-1]
                    if not api and self.command=='HEAD':
                        gate['heads'][key]=gate['heads'].get(key,0)+1
                        if key==gate['reject_key'] and gate['heads'][key]>=3:self.send_response(403);self.send_header('Content-Length','0');self.end_headers();return
                    if not api and self.command=='GET' and len(parsed.path.strip('/').split('/'))>1 and not any(k in q for k in ('list-type','prefix','uploadId','uploads')):
                        gate['gets']+=1
                        if gate['deny_get']:self.send_response(403);self.send_header('Content-Length','0');self.end_headers();return
                    if not api and self.command=='PUT':gate['puts']+=1
                    if not api and self.command=='POST' and 'uploads' in q:gate['creates']+=1
                    if self.headers.get('Transfer-Encoding','').lower()=='chunked':
                        chunks=[]
                        while True:
                            size=int(self.rfile.readline().split(b';')[0],16)
                            if size==0:
                                while self.rfile.readline() not in (b'\r\n',b'\n',b''):pass
                                break
                            chunks.append(self.rfile.read(size));assert self.rfile.read(2)==b'\r\n'
                        data=b''.join(chunks)
                    else:data=self.rfile.read(int(self.headers.get('Content-Length','0')))
                    headers={k:v for k,v in self.headers.items() if k.lower() not in ('host','connection','content-length','transfer-encoding')}
                    if self.command in ('PUT','POST','PATCH') and not any(k.lower()=='content-type' for k in headers):headers['Content-Type']='application/octet-stream'
                    req=urllib.request.Request((url if api else moto_url)+self.path,data=data if self.command in ('POST','PUT','PATCH') else None,headers=headers,method=self.command)
                    try:r=urllib.request.urlopen(req,timeout=120)
                    except urllib.error.HTTPError as e:r=e
                    data=r.read()
                    if api and parsed.path=='/v1/finish' and gate['hold']:
                        report=json.loads(req.data)
                        if report.get('comparison_receipt',{}).get('reason') in ('hash_match','hash_unavailable'):
                            held.set();release.wait(timeout=45)
                    try:
                        self.send_response(r.status)
                        for k,v in r.headers.items():
                            if k.lower() not in ('server','date','connection','transfer-encoding','content-length'):
                                if key in gate['locked'] and k.lower() in ('etag','last-modified'):v=gate['locked'][key][k.lower()]
                                self.send_header(k,v)
                        self.send_header('Content-Length',r.headers.get('Content-Length','0') if self.command=='HEAD' else str(len(data)));self.end_headers()
                        if self.command!='HEAD':self.wfile.write(data)
                    except (BrokenPipeError,ConnectionResetError):pass
                do_GET=do_HEAD=do_POST=do_PUT=do_DELETE=request
            relay=ThreadingHTTPServer(('127.0.0.1',gate_port),Relay);servers.append(relay);threading.Thread(target=relay.serve_forever,daemon=True).start()
            for kind in ['single','metadata','multipart','invalid']:
                key='hashsum-'+kind;put(key,b'good',kind);gate['deny_get']=True
                for algorithm in ['md5','sha1','sha256']:
                    results=[]
                    for binary in [native,reference]:
                        before=gate['gets'];results.append(run('hashsum',algorithm,remote(key,binary),'--base64',binary=binary,settings=rc if binary==reference else config,ok=algorithm=='md5'));assert gate['gets']==before
                    assert results[0]==results[1],(kind,algorithm,results)
                    passed.append(f'S3 {kind} hashsum {algorithm}: backend value/status agree with pinned upstream while data GETs are denied')
            for flags in [['--hash'],['--hash-type','md5'],['--hash-type','sha256']]:
                results=[]
                for binary in [native,reference]:
                    before=gate['gets'];results.append([x.get('Hashes') for x in json.loads(run('lsjson',remote('hashsum-single',binary),*flags,binary=binary,settings=rc if binary==reference else config))]);assert gate['gets']==before
                assert results[0]==results[1],(flags,results)
                passed.append('S3 JSON hashes '+ ' '.join(flags)+' match upstream without object data reads')
            cases=[('single',b'good',False),('metadata',b'good',False),('multipart',b'evil',False),('multipart-invalid',b'evil',False),('invalid',b'good',False),('short',b'good',False),('single',b'evil',True),('metadata',b'evil',True),('wrong-metadata',b'good',True)]
            for mode in ('copyto','moveto'):
                for kind,target_data,writes in cases:
                    results=[]
                    for binary,label in [(native,'rust'),(reference,'go')]:
                        key=f'case-{len(passed)}-{label}';put(key,target_data,kind);source=root/key;source.write_bytes(b'good');os.utime(source,(1700000000,)*2)
                        gate['deny_get']=not writes;before=(gate['gets'],gate['puts']);run(mode,source,remote(key,binary),'--checksum',binary=binary,settings=rc if binary==reference else config)
                        assert (gate['puts']>before[1])==writes,(mode,kind,binary,gate)
                        if not writes:assert gate['gets']==before[0],(mode,kind,'unexpected object GET')
                        results.append((source.exists(),body(key)))
                    assert results[0]==results[1],(mode,kind,results)
                    passed.append(f'{mode} {kind}: pinned upstream and native stored-MD5 result agree; '+('mismatches force actual writes even if bytes were identical' if writes else 'all object data GETs denied and no writes'))
            gate['deny_get']=True
            for mode in ('copyto','moveto'):
                results=[]
                if os.geteuid()==0:not_run.append('non-root unreadable local destination for '+mode);continue
                for binary,label in [(native,'rust'),(reference,'go')]:
                    key='missing-source-hash-'+mode+'-'+label;put(key,b'good','multipart');target=root/key;target.write_bytes(b'evil');target.chmod(0)
                    try:
                        try:target.read_bytes();raise AssertionError('fixture file unexpectedly readable')
                        except PermissionError:pass
                        before=gate['gets'];run(mode,remote(key,binary),target,'--checksum',binary=binary,settings=rc if binary==reference else config)
                        assert gate['gets']==before and exists(key)==(mode=='copyto')
                    finally:target.chmod(0o600)
                    results.append((exists(key),target.read_bytes()))
                assert results[0]==results[1] and results[0][1]==b'evil'
                passed.append('source hash unavailable '+mode+' skips unreadable local target without reading it, matching actual upstream source-first hash checks')
            source=root/'error-source';source.write_bytes(b'good');put('lookup-error',b'good','single');gate['heads']['lookup-error']=0;gate['reject_key']='lookup-error';before=(gate['gets'],gate['puts'])
            run('moveto',source,'objects:lookup-error','--checksum',ok=False);assert source.exists() and (gate['gets'],gate['puts'])==before and body('lookup-error')==b'good';gate['reject_key']=None
            passed.append('stored-hash lookup error propagates without deleting source, writing target or pretending checksum unavailable')
            if previous:
                old=coord(binary=previous);run('submit',source,root/'old-must-not-write','--checksum','--coordinator',url,ok=False)
                with sqlite3.connect(db) as c:assert c.execute('SELECT COUNT(*) FROM jobs').fetchone()[0]==0
                stop(old);passed.append('current client rejects actual v0.17 coordinator before queuing checksum protocol-10 tasks')
            else:not_run.append('actual v0.17 client/coordinator/Worker compatibility')
            coordinator=coord()
            if previous:
                legacy_source=root/'legacy-source';legacy_source.write_bytes(b'same');legacy_target=root/'legacy-target';legacy_target.write_bytes(b'same')
                job=json.loads(run('submit',legacy_source,legacy_target,'--mode','moveto','--checksum','--coordinator',url,binary=previous))['job_id'];old_worker=worker(binary=previous,idle=True)
                assert json.loads(run('status',job,'--wait','--coordinator',url))['state']=='succeeded';stop(old_worker)
                with sqlite3.connect(db) as c:
                    rows=c.execute('SELECT body,receipt,comparison_receipt FROM tasks WHERE job_id=?',(job,)).fetchall();assert all(not json.loads(r[0])['transfer'].get('stored_hashes',False) for r in rows) and any(r[1] for r in rows) and not any(r[2] for r in rows)
                passed.append('actual v0.17 client and Worker preserve legacy download-SHA receipts and execute protocol-9 checksum tasks on upgraded coordinator')
            for reject_hash_change in (False,True):
                held.clear();release.clear();key=f'recover-target-{reject_hash_change}';put(key,b'good','single-metadata')
                source=root/f'recover-source-{reject_hash_change}';source.write_bytes(b'good');os.utime(source,(1700000000,)*2)
                job=json.loads(run('submit',source,'objects:'+key,'--mode','moveto','--checksum','--coordinator',url))['job_id']
                headers={'X-Rustclone-Protocol':'4','X-Rustclone-Crypt':'1','X-Rustclone-Transfer':'1','X-Rustclone-Update':'1','X-Rustclone-Comparison':'1'}
                assert rpc('/v1/claim',{},headers)['lease'] is None
                if previous and not reject_hash_change:
                    old_worker=worker(binary=previous,idle=True);assert old_worker.wait(timeout=10)==0
                    passed.append('actual v0.17 Worker with comparison capability exits idle without claiming new stored-hash tasks')
                gate['hold']=True;before=gate['gets'];first=worker(via=endpoint);assert held.wait(timeout=25),'hash finish not reached'
                with sqlite3.connect(db) as c:
                    proof=json.loads(c.execute("SELECT comparison_receipt FROM tasks WHERE job_id=? AND action='remove_source'",(job,)).fetchone()[0]);assert proof['reason']=='hash_match' and proof['hash']['algorithm']=='md5' and proof['hash']['source']==hashlib.md5(b'good').hexdigest()
                first.kill();first.wait();stop(coordinator);gate['hold']=False;release.set()
                if reject_hash_change:
                    info=s3.head_object(Bucket='hash-fixture',Key=key);gate['locked'][key]={k:info['ResponseMetadata']['HTTPHeaders'][k] for k in ('etag','last-modified')}
                    s3.copy_object(Bucket='hash-fixture',Key=key,CopySource={'Bucket':'hash-fixture','Key':key},MetadataDirective='REPLACE',Metadata={'md5chksum':base64.b64encode(hashlib.md5(b'evil').digest()).decode()})
                coordinator=coord();workers=[worker(),worker()];status=json.loads(run('status',job,'--wait','--coordinator',url,ok=not reject_hash_change))
                assert status['state']==('failed' if reject_hash_change else 'succeeded') and source.exists()==reject_hash_change and body(key)==b'good' and gate['gets']==before,status
                for p in workers:stop(p)
                if reject_hash_change:
                    with sqlite3.connect(db) as c:assert 'stored checksum availability or value changed' in c.execute("SELECT error FROM tasks WHERE job_id=? AND action='remove_source'",(job,)).fetchone()[0]

                    s3.copy_object(Bucket='hash-fixture',Key=key,CopySource={'Bucket':'hash-fixture','Key':key},MetadataDirective='REPLACE',Metadata={'md5chksum':base64.b64encode(hashlib.md5(b'good').digest()).decode()})
                    run('retry',job,'--coordinator',url);workers=[worker(),worker()];assert json.loads(run('status',job,'--wait','--coordinator',url))['state']=='succeeded' and not source.exists() and gate['gets']==before
                    for p in workers:stop(p)
                    passed.append('persisted MD5 proof detects changed metadata hash even when ETag/time stay fixed; source retained, retry uses original proof after correct hash restored')
                else:passed.append('committed MD5 finish reply lost, Worker killed and coordinator restarted: two Workers finish source deletion with zero object data GETs')
            stop(coordinator)
            s3.put_bucket_versioning(Bucket='hash-fixture',VersioningConfiguration={'Status':'Enabled'})
            before=gate['gets']
            for binary,label in [(native,'rust'),(reference,'go')]:
                src='version-source-'+label;dst='version-target-'+label;put(src,b'good','single');put(dst,b'good','single')
                version=s3.head_object(Bucket='hash-fixture',Key=src)['VersionId'];target_version=s3.head_object(Bucket='hash-fixture',Key=dst)['VersionId']
                run('moveto',remote(src,binary),remote(dst,binary),'--checksum',binary=binary,settings=rc if binary==reference else config)
                assert not exists(src) and body(dst)==b'good' and s3.head_object(Bucket='hash-fixture',Key=dst)['VersionId']==target_version
                assert s3.get_object(Bucket='hash-fixture',Key=src,VersionId=version)['Body'].read()==b'good'
            assert gate['gets']==before
            passed.append('versioned S3 MD5-only moves retain target generation and old source version while removing live source, matching pinned upstream without object GET')
        finally:
            release.set()
            for p in reversed(processes):stop(p)
            for s in servers:s.shutdown();s.server_close()
    print(json.dumps({'passed':passed,'reference':'rclone v1.76.0','previous_binary_sha256':hashlib.sha256(Path(previous).read_bytes()).hexdigest() if previous else None,'not_run':not_run,'scope':'native local/S3 stored MD5, metadata-only fallback and durable checksum source removal on loopback; native TOS adapter has separate transport contracts, real cloud/provider/hash variants remain unverified'},indent=2))

if __name__=='__main__':main()
