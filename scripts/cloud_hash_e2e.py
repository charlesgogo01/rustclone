#!/usr/bin/env python3
"""Azure/GCS system MD5 parity, no-data-read checks and durable move recovery."""
import xml.etree.ElementTree as ET
from datetime import datetime,timezone
import argparse,base64,hashlib,json,os,sqlite3,subprocess,tempfile,threading,time,urllib.error,urllib.parse,urllib.request
from pathlib import Path
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from comparison_e2e import port,stop
ACCOUNT='devstoreaccount1'
KEY='Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=='


def main():
    ap=argparse.ArgumentParser();ap.add_argument('--binary',required=True);ap.add_argument('--rclone',required=True);ap.add_argument('--azurite',required=True);ap.add_argument('--fake-gcs-server',required=True);ap.add_argument('--previous-binary');args=ap.parse_args()
    native=str(Path(args.binary).resolve());reference=str(Path(args.rclone).resolve());previous=str(Path(args.previous_binary).resolve()) if args.previous_binary else None
    if previous:assert subprocess.check_output([previous,'--version'],text=True).strip()=='rustclone 0.18.0'
    from azure.storage.blob import BlobServiceClient,ContentSettings
    from google.cloud import storage
    from google.auth.credentials import AnonymousCredentials
    processes=[];servers=[];passed=[];not_run=[];held=threading.Event();release=threading.Event()
    env={k:v for k,v in os.environ.items() if not k.startswith(('RCLONE_','AWS_','AZURE_','GOOGLE_'))};env.update(CLOUD_AZURE_KEY=KEY,RUSTCLONE_RCLONE_BIN='/must-not-run-rclone',RUSTCLONE_CLUSTER_TOKEN='cloud-hash-fixture-token')
    with tempfile.TemporaryDirectory(prefix='rustclone-cloud-hash-') as tmp,open(Path(tmp)/'services.log','w') as log:
        root=Path(tmp);az_port=port();gs_port=port();az_front=port();gs_front=port();coord_port=port();api_port=port()
        backends={'az':f'http://127.0.0.1:{az_port}','gs':f'http://127.0.0.1:{gs_port}'};fronts={'az':f'http://127.0.0.1:{az_front}','gs':f'http://127.0.0.1:{gs_front}'};url=f'http://127.0.0.1:{coord_port}';api_url=f'http://127.0.0.1:{api_port}';db=root/'queue.db'
        state={p:{'deny':True,'reads':0,'writes':0,'metadata_writes':0,'mode':{}} for p in backends};control={'hold':False}
        class Handler(BaseHTTPRequestHandler):
            def log_message(self,*args):pass
            def request(self):
                provider=self.server.provider;api=provider=='api';parsed=urllib.parse.urlsplit(self.path);query=urllib.parse.parse_qs(parsed.query)
                key=urllib.parse.unquote(parsed.path.split('/first/',1)[-1] if provider=='az' else parsed.path.split('/o/',1)[-1])
                if not api:
                    data_read=self.command=='GET' and ((provider=='az' and '/first/' in parsed.path and 'comp' not in query) or (provider=='gs' and (query.get('alt')==['media'] or parsed.path.startswith('/download/'))))
                    if data_read:
                        state[provider]['reads']+=1
                        if state[provider]['deny']:self.send_response(403);self.send_header('Content-Length','0');self.end_headers();return
                    if self.command in ('PUT','POST','PATCH'):
                        if (provider=='az' and query.get('comp')==['metadata']) or (provider=='gs' and (self.command=='PATCH' or '/copyTo/' in parsed.path)):
                            state[provider]['metadata_writes']+=1
                        else:state[provider]['writes']+=1
                if self.headers.get('Transfer-Encoding','').lower()=='chunked':
                    chunks=[]
                    while True:
                        n=int(self.rfile.readline().split(b';')[0],16)
                        if not n:
                            while self.rfile.readline() not in (b'\r\n',b'\n',b''):pass
                            break
                        chunks.append(self.rfile.read(n));assert self.rfile.read(2)==b'\r\n'
                    body=b''.join(chunks)
                else:body=self.rfile.read(int(self.headers.get('Content-Length','0')))
                headers={k:v for k,v in self.headers.items() if k.lower() not in ('host','content-length','transfer-encoding','connection')}
                # urllib otherwise injects form content type; an empty field keeps
                # Azure's signed canonical value identical to the absent field.
                if self.command in ('PUT','POST','PATCH') and not any(k.lower()=='content-type' for k in headers):headers['Content-Type']=''
                req=urllib.request.Request((url if api else backends[provider])+self.path,data=body if self.command in ('PUT','POST','PATCH') else None,headers=headers,method=self.command)
                try:r=urllib.request.urlopen(req,timeout=120)
                except urllib.error.HTTPError as e:r=e
                data=r.read();response_headers=[(k,v) for k,v in r.headers.items() if k.lower() not in ('content-length','transfer-encoding','connection','server','date')]
                if not api and r.status==200:
                    mode=state[provider]['mode'].get(key)
                    if provider=='az' and self.command=='HEAD' and mode:
                        response_headers=[(k,v) for k,v in response_headers if k.lower()!='content-md5']
                        if mode!='missing':
                            value='invalid Base64' if mode=='invalid' else base64.b64encode(hashlib.md5(b'evil').digest()).decode()
                            if mode=='padbits':value=noncanonical(base64.b64encode(hashlib.md5(b'good').digest()).decode())
                            response_headers.append(('Content-MD5',value))
                    if provider=='gs' and '/o/' in parsed.path and query.get('alt')!=['media'] and not parsed.path.startswith('/download/') and data:
                        value=json.loads(data)
                        if isinstance(value,dict) and value.get('name')==key and mode:
                            if mode=='missing':value.pop('md5Hash',None)
                            elif mode=='invalid':value['md5Hash']='invalid Base64'
                            elif mode=='type':value['md5Hash']=42
                            elif mode=='padbits':value['md5Hash']=noncanonical(base64.b64encode(hashlib.md5(b'good').digest()).decode())
                            elif mode=='crlf':value['md5Hash']='\r\n'.join([base64.b64encode(hashlib.md5(b'good').digest()).decode()[:8],base64.b64encode(hashlib.md5(b'good').digest()).decode()[8:]])
                            else:value['md5Hash']=base64.b64encode(hashlib.md5(b'evil').digest()).decode()
                            data=json.dumps(value).encode()
                # Keep list and object metadata consistent for check fixtures.
                # Rclone's cloud backends can reuse MD5 from list responses.
                if not api and r.status==200 and self.command=='GET' and query.get('comp')==['list'] and provider=='az':
                    xml=ET.fromstring(data)
                    for item in xml.findall('.//Blob'):
                        name=item.findtext('Name');mode=state[provider]['mode'].get(name)
                        if mode=='missing' and name.startswith('check-'):
                            props=item.find('Properties')
                            for digest in list(props.findall('Content-MD5')):props.remove(digest)
                    data=ET.tostring(xml,encoding='utf-8',xml_declaration=True)
                if not api and r.status==200 and provider=='gs' and self.command=='GET' and '/o' in parsed.path and data and not data_read:
                    document=json.loads(data)
                    items=document.get('items',[]) if isinstance(document,dict) else []
                    if isinstance(document,dict) and 'name' in document:items=[document]
                    for item in items:
                        name=item.get('name','')
                        if name.startswith('check-') and state[provider]['mode'].get(name)=='missing':item.pop('md5Hash',None)
                        # The emulator can populate mediaLink using its backend host.
                        # Route that link through the same data-read gate as native GETs.
                        if isinstance(item.get('mediaLink'),str):
                            media=urllib.parse.urlsplit(item['mediaLink'])
                            item['mediaLink']=fronts['gs']+media.path+('?' + media.query if media.query else '')
                    data=json.dumps(document).encode()
                if api and parsed.path=='/v1/finish' and control['hold']:
                    report=json.loads(body)
                    if report.get('comparison_receipt',{}).get('reason') in ('hash_match','hash_unavailable'):held.set();release.wait(timeout=45)
                try:
                    self.send_response(r.status)
                    for k,v in response_headers:self.send_header(k,v)
                    self.send_header('Content-Length',r.headers.get('Content-Length','0') if self.command=='HEAD' else str(len(data)));self.end_headers()
                    if self.command!='HEAD':self.wfile.write(data)
                except (BrokenPipeError,ConnectionResetError):pass
            do_GET=do_HEAD=do_PUT=do_POST=do_PATCH=do_DELETE=request
        def noncanonical(value):
            alphabet='ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/'
            return value[:-3]+alphabet[alphabet.index(value[-3])|1]+'=='
        for provider,p in [('az',az_front),('gs',gs_front),('api',api_port)]:
            server=ThreadingHTTPServer(('127.0.0.1',p),Handler);server.provider=provider;servers.append(server);threading.Thread(target=server.serve_forever,daemon=True).start()
        endpoint=backends['az']+'/'+ACCOUNT
        azure=BlobServiceClient(endpoint,credential=KEY,api_version='2023-11-03')
        gcs=storage.Client(project='fixture',credentials=AnonymousCredentials(),client_options={'api_endpoint':backends['gs']})
        config=root/'native.toml';config.write_text(f'[services.az]\nkind="azure-blob"\naccount="{ACCOUNT}"\ncontainer="first"\nendpoint="{fronts["az"]}/{ACCOUNT}"\naccess_key_env="CLOUD_AZURE_KEY"\nallow_http=true\n[services.gs]\nkind="gcs"\nbucket="first"\nendpoint="{fronts["gs"]}"\nanonymous=true\nallow_http=true\n')
        rc=root/'rclone.conf';rc.write_text(f'[az]\ntype=azureblob\naccount={ACCOUNT}\nkey={KEY}\nendpoint={fronts["az"]}/{ACCOUNT}\n[gs]\ntype=google cloud storage\nendpoint={fronts["gs"]}/storage/v1/\nanonymous=true\nbucket_policy_only=true\nno_check_bucket=true\nencoding=None\n')
        def remote(provider,key,binary=native):return provider+':'+('first/' if binary==reference else '')+key
        def run(*argv,binary=native,ok=True):
            result=subprocess.run([binary,'--config',str(rc if binary==reference else config),*map(str,argv)],env=env,capture_output=True,timeout=180)
            assert (result.returncode==0)==ok,(argv,result.returncode,result.stderr.decode(errors='replace'),(root/'services.log').read_text()[-1800:]);return result.stdout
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
                assert p.poll() is None and time.monotonic()<end;time.sleep(.05)
        def worker(binary=native,via=url,idle=False):
            argv=[binary,'--config',str(config),'worker','--coordinator',via,'--transfers','1']
            if idle:argv+=['--idle-exit-seconds','1']
            p=subprocess.Popen(argv,env=env,stdout=log,stderr=log);processes.append(p);return p
        def put(provider,key,data,mtime=None):
            metadata={'md5chksum':base64.b64encode(hashlib.md5(b'evil').digest()).decode()}
            if mtime:metadata.update(mtime=mtime,custom='keep')
            if provider=='az':azure.get_blob_client('first',key).upload_blob(data,overwrite=True,metadata=metadata,content_settings=ContentSettings(content_md5=hashlib.md5(data).digest()))
            else:
                blob=gcs.bucket('first').blob(key);blob.metadata=metadata;blob.upload_from_string(data,content_type='application/octet-stream')
        def body(provider,key):return azure.get_blob_client('first',key).download_blob().readall() if provider=='az' else gcs.bucket('first').blob(key).download_as_bytes()
        def exists(provider,key):
            if provider=='az':return azure.get_blob_client('first',key).exists()
            return gcs.bucket('first').blob(key).exists()
        try:
            az=subprocess.Popen([str(Path(args.azurite).resolve()),'--blobHost','127.0.0.1','--blobPort',str(az_port),'--location',str(root/'azurite'),'--silent','--disableTelemetry','--disableProductStyleUrl','--skipApiVersionCheck'],env=env,stdout=log,stderr=log);processes.append(az)
            gs=subprocess.Popen([str(Path(args.fake_gcs_server).resolve()),'-scheme','http','-host','127.0.0.1','-port',str(gs_port),'-backend','memory','-external-url',fronts['gs'],'-public-host',f'127.0.0.1:{gs_front}'],env=env,stdout=log,stderr=log);processes.append(gs)
            for provider in ['az','gs']:
                end=time.monotonic()+30
                while True:
                    try:
                        if provider=='az':azure.create_container('first')
                        else:gcs.create_bucket('first')
                        break
                    except Exception:assert time.monotonic()<end and az.poll() is None and gs.poll() is None,'fixture readiness';time.sleep(.05)
            for provider in ['az','gs']:
                for command in ['copyto','moveto']:
                    for different_time in [False,True]:
                        results=[]
                        for binary,label in [(native,'rust'),(reference,'go')]:
                            key=f'default-{len(passed)}-{label}';source=root/key;source.write_bytes(b'good');os.utime(source,ns=(1700000100123456789,)*2)
                            put(provider,key,b'good' if different_time else b'evil','2023-11-14T22:13:20.123456789Z' if different_time else '2023-11-14T22:15:00.123456789Z')
                            state[provider]['deny']=True;before=dict(state[provider]);run(command,source,remote(provider,key,binary),binary=binary)
                            assert state[provider]['reads']==before['reads'] and state[provider]['writes']==before['writes'],(provider,command,different_time,state[provider],before)
                            assert state[provider]['metadata_writes']-before['metadata_writes']==int(different_time),(provider,command,different_time,state[provider],before)
                            metadata=azure.get_blob_client('first',key).get_blob_properties().metadata if provider=='az' else gcs.bucket('first').get_blob(key).metadata
                            if provider=='az':metadata={k.lower():v for k,v in metadata.items()}
                            actual=metadata.get('mtime','')
                            assert datetime.fromisoformat(actual).astimezone(timezone.utc).isoformat()=='2023-11-14T22:15:00.123456+00:00' and '.123456789' in actual and metadata.get('custom')=='keep',(provider,command,different_time,binary,metadata)
                            results.append((source.exists(),body(provider,key)))
                        assert results[0]==results[1],(provider,command,different_time,results)
                        passed.append(f'{provider} default {command} '+('MD5 match repairs mtime metadata only' if different_time else 'same size/mtime skips differing bytes')+' with data GET/write denied and upstream parity')
            for provider in ['az','gs']:
                modes=['match','different','missing','invalid','padbits']+(['crlf','type'] if provider=='gs' else [])
                for command in ['copyto','moveto']:
                    for mode in modes:
                        results=[]
                        for binary,label in [(native,'rust'),(reference,'go')]:
                            key=f'case-{len(passed)}-{label}';data=b'evil' if mode in ('different','missing','invalid','type') else b'good';put(provider,key,data)
                            state[provider]['mode'][key]=mode if mode not in ('match','different') else None
                            source=root/key;source.write_bytes(b'good');os.utime(source,(1700000000,)*2)
                            writes=mode=='different';failed=(provider=='az' and mode=='invalid') or mode=='type';state[provider]['deny']=not writes
                            before=(state[provider]['reads'],state[provider]['writes']);run(command,source,remote(provider,key,binary),'--checksum',binary=binary,ok=not failed)
                            assert (state[provider]['writes']>before[1])==writes
                            if not writes:assert state[provider]['reads']==before[0]
                            results.append((source.exists(),body(provider,key)))
                        assert results[0]==results[1],(provider,command,mode,results)
                        passed.append(f'{provider} {command} {mode}: actual upstream bytes/source retention agree; '+('hash mismatch writes and verifies' if writes else 'object data GETs denied'))
            # Hash commands request backend values by default and never invent a
            # download for unsupported algorithms or missing per-object MD5.
            for provider in ['az','gs']:
                for algorithm in ['md5','sha1','sha256','crc32c']:
                    for download in [False,True]:
                        key=f'hashsum-{provider}-{algorithm}-{download}';put(provider,key,b'good');outputs=[]
                        for binary in [native,reference]:
                            state[provider]['deny']=not download;before=state[provider]['reads']
                            out=run('hashsum',algorithm,remote(provider,key,binary),*(['--download'] if download else []),'--base64',binary=binary,ok=download or algorithm=='md5');outputs.append(out)
                            if not download:assert state[provider]['reads']==before
                        assert outputs[0]==outputs[1],(provider,algorithm,download,outputs)
                        passed.append(f'{provider} hashsum {algorithm} download={download}: upstream bytes/status and backend-only no-data-read parity')
                key='check-hashsum-missing-'+provider;put(provider,key,b'good');state[provider]['mode'][key]='missing';state[provider]['deny']=True
                outputs=[]
                for binary in [native,reference]:outputs.append(run('md5sum',remote(provider,key,binary),binary=binary))
                assert outputs[0]==outputs[1] and outputs[0]==b' '*34+key.encode()+b'\n',outputs
                passed.append(f'{provider} unavailable object MD5 prints width-padded empty value without downloading')
                key='hashjson-'+provider;put(provider,key,b'good')
                for flags in [['--hash'],['--hash-type','sha256'],['--hash-type','md5']]:
                    values=[]
                    for binary in [native,reference]:
                        before=state[provider]['reads'];data=json.loads(run('lsjson',remote(provider,key,binary),*flags,binary=binary));assert state[provider]['reads']==before;values.append([x.get('Hashes') for x in data])
                    assert values[0]==values[1],(provider,flags,values)
                    passed.append(f'{provider} lsjson backend hashes '+ ' '.join(flags)+' match upstream with data GET denied')
            # Check has its own versioned behavior: default provider MD5, explicit download.
            check_source=root/'check-source';check_source.mkdir();(check_source/'file').write_bytes(b'good')
            for provider in ['az','gs']:
                for mode in ['match','different','missing']:
                    prefix=f'check-{provider}-{mode}';key=prefix+'/file';data=b'good' if mode=='match' else b'evil';put(provider,key,data)
                    state[provider]['mode'][key]=mode if mode in ('missing','invalid') else None
                    failed=mode=='different' or (provider=='az' and mode=='invalid')
                    state[provider]['deny']=True;before=state[provider]['reads']
                    for binary in [native,reference]:run('check',check_source,remote(provider,prefix,binary),binary=binary,ok=not failed)
                    assert state[provider]['reads']==before
                    passed.append(f'{provider} check {mode}: actual upstream status agrees while every object data GET is denied')
                    state[provider]['deny']=False
                    for binary in [native,reference]:
                        before=state[provider]['reads'];run('check',check_source,remote(provider,prefix,binary),'--download',binary=binary,ok=mode=='match');assert state[provider]['reads']>before,(provider,mode,binary,before,state[provider],(root/'services.log').read_text()[-1200:])
                    passed.append(f'{provider} check --download {mode}: reads actual bytes independent of stored MD5')
            checksum_file=root/'SUMS'
            for provider in ['az','gs']:
                prefix=f'checksum-{provider}';put(provider,prefix+'/file',b'good')
                for algorithm,download in [('md5',False),('sha256',False),('md5',True),('sha256',True)]:
                    checksum_file.write_text(getattr(hashlib,algorithm)(b'good').hexdigest()+'  file\n')
                    state[provider]['deny']=not download;before=state[provider]['reads']
                    for binary in [native,reference]:
                        flags=['--download'] if download else []
                        run('checksum',algorithm,checksum_file,remote(provider,prefix,binary),*flags,binary=binary,ok=download or algorithm=='md5')
                    assert (state[provider]['reads']>before)==download
                    passed.append(f'{provider} checksum {algorithm} download={download}: actual upstream status and data-read behavior agree')
            for source_provider,target_provider in [('az','gs'),('gs','az')]:
                for command in ['copyto','moveto']:
                    for provider in ['az','gs']:state[provider]['deny']=True
                    source='cross-source-'+str(len(passed));target='cross-target-'+str(len(passed));put(source_provider,source,b'good');put(target_provider,target,b'good');before=sum(v['reads'] for v in state.values())
                    run(command,remote(source_provider,source),remote(target_provider,target),'--checksum')
                    assert exists(source_provider,source)==(command=='copyto') and body(target_provider,target)==b'good' and sum(v['reads'] for v in state.values())==before
                    passed.append(f'native {source_provider} to {target_provider} {command} compares provider MD5 without downloading either object')
            if previous:
                old=coord(binary=previous);src=root/'unsupported';src.write_bytes(b'good');run('submit',src,'az:unsupported','--checksum','--coordinator',url,ok=False)
                with sqlite3.connect(db) as c:assert c.execute('SELECT COUNT(*) FROM jobs').fetchone()[0]==0
                stop(old);passed.append('current client rejects actual v0.18 coordinator before queuing cloud checksum protocol-11 jobs')
            else:not_run.append('actual v0.18 client/coordinator/Worker compatibility')
            coordinator=coord()
            if previous:
                for p in state.values():p['deny']=False
                src=root/'legacy-source';src.write_bytes(b'good');put('az','legacy-target',b'good')
                job=json.loads(run('submit',src,'az:legacy-target','--mode','moveto','--checksum','--coordinator',url,binary=previous))['job_id'];old_worker=worker(binary=previous,idle=True)
                assert json.loads(run('status',job,'--wait','--coordinator',url))['state']=='succeeded';stop(old_worker)
                with sqlite3.connect(db) as c:
                    rows=c.execute('SELECT body,receipt,comparison_receipt FROM tasks WHERE job_id=?',(job,)).fetchall();assert all(not json.loads(r[0])['transfer'].get('cloud_hashes',False) for r in rows) and any(r[1] for r in rows) and not any(r[2] for r in rows)
                passed.append('actual v0.18 client/Worker preserve legacy Azure download-SHA semantics on the new coordinator')
            for p in state.values():p['deny']=True
            for provider in ['az','gs']:
                for change in [False,True]:
                    held.clear();release.clear();target=f'recover-{provider}-{change}';put(provider,target,b'good');src=root/target;src.write_bytes(b'good');os.utime(src,(1700000000,)*2)
                    job=json.loads(run('submit',src,remote(provider,target),'--mode','moveto','--checksum','--coordinator',url))['job_id']
                    headers={'X-Rustclone-Protocol':'4','X-Rustclone-Crypt':'1','X-Rustclone-Transfer':'1','X-Rustclone-Update':'1','X-Rustclone-Comparison':'1','X-Rustclone-Stored-Hashes':'1'}
                    assert rpc('/v1/claim',{},headers)['lease'] is None
                    if previous and provider=='az' and not change:
                        old_worker=worker(binary=previous,idle=True);assert old_worker.wait(timeout=10)==0
                        with sqlite3.connect(db) as c:assert c.execute('SELECT SUM(attempts) FROM tasks WHERE job_id=?',(job,)).fetchone()[0]==0
                        passed.append('actual v0.18 stored-hash-capable Worker cannot claim cloud-semantics tasks or increment attempts')
                    control['hold']=True;before=sum(v['reads'] for v in state.values());first=worker(via=api_url);assert held.wait(timeout=25),'cloud hash finish not reached'
                    with sqlite3.connect(db) as c:
                        proof=json.loads(c.execute("SELECT comparison_receipt FROM tasks WHERE job_id=? AND action='remove_source'",(job,)).fetchone()[0]);assert proof['hash']['cloud'] and proof['hash']['destination']==hashlib.md5(b'good').hexdigest()
                    first.kill();first.wait();stop(coordinator);control['hold']=False;release.set()
                    if change:state[provider]['mode'][target]='changed'
                    coordinator=coord();workers=[worker(),worker()];status=json.loads(run('status',job,'--wait','--coordinator',url,ok=not change))
                    assert status['state']==('failed' if change else 'succeeded') and src.exists()==change and body(provider,target)==b'good' and sum(v['reads'] for v in state.values())==before,status
                    for p in workers:stop(p)
                    if change:
                        with sqlite3.connect(db) as c:assert 'stored checksum availability or value changed' in c.execute("SELECT error FROM tasks WHERE job_id=? AND action='remove_source'",(job,)).fetchone()[0]
                        state[provider]['mode'].pop(target);run('retry',job,'--coordinator',url);workers=[worker(),worker()];assert json.loads(run('status',job,'--wait','--coordinator',url))['state']=='succeeded' and not src.exists()
                        for p in workers:stop(p)
                    passed.append(f'{provider} persisted MD5 survives finish-response loss, killed Worker and restart; '+('changed hash retains source and retry keeps original record' if change else 'two Workers remove only source with zero object GETs'))
            stop(coordinator)
        finally:
            release.set()
            for p in reversed(processes):stop(p)
            for s in servers:s.shutdown();s.server_close()
    print(json.dumps({'passed':passed,'reference':'rclone v1.76.0','previous_binary_sha256':hashlib.sha256(Path(previous).read_bytes()).hexdigest() if previous else None,'not_run':not_run,'scope':'Azure Blob Content-MD5 and GCS md5Hash metadata reads through independent emulators; no actual cloud IAM, all malformed checksum lengths, all vendor hashes or physical multi-host deployment'},indent=2))

if __name__=='__main__':main()
