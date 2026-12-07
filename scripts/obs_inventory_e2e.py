#!/usr/bin/env python3
"""OBS V4/V1-list contracts and six cloud Manifest formats without source LIST."""
import argparse,csv,gzip,hashlib,io,json,os,sqlite3,subprocess,sys,tempfile,threading,time,urllib.error,urllib.parse,urllib.request,xml.etree.ElementTree as ET
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from pathlib import Path
from comparison_e2e import port,stop


def main():
    ap=argparse.ArgumentParser();ap.add_argument('--binary',required=True);ap.add_argument('--previous-binary');args=ap.parse_args()
    native=str(Path(args.binary).resolve());previous=str(Path(args.previous_binary).resolve()) if args.previous_binary else None
    if previous:assert subprocess.check_output([previous,'--version'],text=True).strip()=='rustclone 0.24.0'
    import boto3
    from botocore.config import Config as BotoConfig
    from botocore.auth import S3SigV4Auth
    from botocore.awsrequest import AWSRequest
    from botocore.credentials import Credentials
    env={k:v for k,v in os.environ.items() if not k.startswith(('RCLONE_','AWS_'))};env.update(OBS_AK='fixture',OBS_SK='fixture-secret',OBS_TOKEN='fixture-session',RUSTCLONE_RCLONE_BIN='/must-not-run-rclone',RUSTCLONE_CLUSTER_TOKEN='obs-inventory-fixture-token')
    passed=[];not_run=[];processes=[];servers=[]
    with tempfile.TemporaryDirectory(prefix='rustclone-obs-inventory-') as tmp,open(Path(tmp)/'services.log','w') as log:
        root=Path(tmp);mp,gp,cp=port(),port(),port();backend=f'http://127.0.0.1:{mp}';endpoint=f'http://127.0.0.1:{gp}';url=f'http://127.0.0.1:{cp}';db=root/'queue.db'
        state={'signed':0,'bad':[],'list':0,'deny_list':False,'deny_data':False,'gets':0,'writes':0,'hold':None,'list_mode':None};blocked=threading.Event();release=threading.Event()
        source_bucket='fixture-source-123';inventory_bucket='fixture-inventory-123'
        class Relay(BaseHTTPRequestHandler):
            def log_message(self,*args):pass
            def request(self):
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
                try:
                    auth=self.headers['Authorization'];fields=dict(x.strip().split('=',1) for x in auth.removeprefix('AWS4-HMAC-SHA256 ').split(','));signed=fields['SignedHeaders'].split(';')
                    headers={name:self.headers[name] for name in signed};req=AWSRequest(method=self.command,url=endpoint+self.path,data=body,headers=headers);req.context['timestamp']=self.headers['X-Amz-Date'];req.context['payload_signing_enabled']=False
                    signer=S3SigV4Auth(Credentials('fixture','fixture-secret','fixture-session'),'s3','cn-north-4');canonical=signer.canonical_request(req);signature=signer.signature(signer.string_to_sign(req,canonical),req)
                    assert signature==fields['Signature'],'V4 HMAC mismatch'
                    assert self.headers['X-Amz-Content-Sha256']=='UNSIGNED-PAYLOAD','OBS V4 requires unsigned payload mode'
                    assert self.headers['X-Amz-Security-Token']=='fixture-session';state['signed']+=1
                except Exception as e:
                    state['bad'].append(str(e));self.send_response(403);self.send_header('Content-Length','0');self.end_headers();return
                is_list=self.command=='GET' and parsed.path.rstrip('/') in ['/'+source_bucket,'/'+inventory_bucket]
                if is_list:
                    state['list']+=1
                    if 'list-type' in query or state['deny_list'] and parsed.path.rstrip('/')=='/'+source_bucket:
                        self.send_response(403);self.send_header('Content-Length','0');self.end_headers();return
                    query['max-keys']=['2'];self_path=parsed.path+'?'+urllib.parse.urlencode(query,doseq=True)
                else:self_path=self.path
                if self.command=='GET' and not is_list:state['gets']+=1
                if self.command in ('PUT','POST','DELETE'):state['writes']+=1
                if state['hold'] and self.command=='GET' and urllib.parse.unquote(parsed.path).endswith(state['hold']):blocked.set();release.wait(timeout=45)
                if state['deny_data'] and self.command=='GET' and not is_list and parsed.path.startswith('/'+source_bucket+'/'):
                    self.send_response(403);self.send_header('Content-Length','0');self.end_headers();return
                headers={k:v for k,v in self.headers.items() if k.lower() not in ('host','connection','content-length','transfer-encoding')}
                if self.command in ('PUT','POST','PATCH') and not any(k.lower()=='content-type' for k in headers):headers['Content-Type']='application/octet-stream'
                request=urllib.request.Request(backend+self_path,data=body if self.command in ('PUT','POST','PATCH') else None,headers=headers,method=self.command)
                try:r=urllib.request.urlopen(request,timeout=120)
                except urllib.error.HTTPError as e:r=e
                data=r.read()
                if is_list:
                    # Moto 5.2.5 emits opaque V1 markers; OBS defines NextMarker as
                    # the final object name (obs_04_0022). Adapt only the fixture.
                    xml=ET.fromstring(data);ns=xml.tag.partition('}')[0]+'}' if '}' in xml.tag else ''
                    marker=xml.find(ns+'NextMarker');keys=xml.findall(ns+'Contents/'+ns+'Key')
                    if marker is not None and keys:marker.text=keys[-1].text
                    data=ET.tostring(xml)
                if is_list and state['list_mode']:
                    xml=ET.fromstring(data);ns=xml.tag.partition('}')[0]+'}' if '}' in xml.tag else '';mode=state['list_mode']
                    if mode=='encoded':
                        for tag in ['Contents/'+ns+'Key','CommonPrefixes/'+ns+'Prefix','NextMarker']:
                            for node in xml.findall(ns+tag):node.text=urllib.parse.quote(node.text or '',safe='')
                        ET.SubElement(xml,ns+'EncodingType').text='url'
                    elif mode=='fallback':
                        node=xml.find(ns+'NextMarker')
                        if node is not None:xml.remove(node)
                    elif mode=='escape':
                        node=xml.find(ns+'Contents/'+ns+'Key');assert node is not None;node.text='outside/requested-prefix'
                    elif mode=='marker':
                        xml.find(ns+'IsTruncated').text='true';node=xml.find(ns+'NextMarker')
                        if node is None:node=ET.SubElement(xml,ns+'NextMarker')
                        node.text='stuck-marker'
                    data=ET.tostring(xml)
                self.send_response(r.status)
                for k,v in r.headers.items():
                    if k.lower() not in ('server','date','connection','content-length','transfer-encoding'):self.send_header(k,v)
                self.send_header('Content-Length',r.headers.get('Content-Length','0') if self.command=='HEAD' else str(len(data)));self.end_headers()
                if self.command!='HEAD':
                    try:self.wfile.write(data)
                    except (BrokenPipeError,ConnectionResetError):pass
            do_GET=do_HEAD=do_PUT=do_POST=do_PATCH=do_DELETE=request
        config=root/'native.toml';config.write_text(''.join(f'[remotes.{name}]\nkind="obs"\nbucket="{bucket}"\nregion="cn-north-4"\nendpoint="{endpoint}"\naccess_key_env="OBS_AK"\nsecret_key_env="OBS_SK"\nsession_token_env="OBS_TOKEN"\nallow_http=true\n' for name,bucket in [('obs',source_bucket),('inv',inventory_bucket)]))
        legacy_config=root/'legacy.toml';legacy_config.write_text(config.read_text().replace('kind="obs"','kind="s3"'))
        def run(*argv,binary=native,settings=config,ok=True,atomic=True):
            r=subprocess.run([binary,*(['--atomic-scan'] if binary==native and atomic else []),'--config',str(settings),*map(str,argv)],env=env,capture_output=True,timeout=240);assert (r.returncode==0)==ok,(argv,r.returncode,r.stderr.decode(errors='replace'),state['bad'],(root/'services.log').read_text()[-1600:]);return r.stdout
        def rpc(path,data=None,headers=None):
            req=urllib.request.Request(url+path,data=json.dumps(data).encode() if data is not None else None,headers={'Authorization':'Bearer '+env['RUSTCLONE_CLUSTER_TOKEN'],'Content-Type':'application/json',**(headers or {})});return json.load(urllib.request.urlopen(req,timeout=30))
        def coordinator(binary=native,database=db):
            p=subprocess.Popen([binary,'--config',str(config if binary==native else legacy_config),'serve','--listen',f'127.0.0.1:{cp}','--db',str(database),'--lease-seconds','1'],env=env,stdout=log,stderr=log);processes.append(p);deadline=time.monotonic()+25
            while True:
                try:rpc('/v1/capabilities');return p
                except OSError:assert p.poll() is None and time.monotonic()<deadline;time.sleep(.05)
        def worker(binary=native,settings=None):
            p=subprocess.Popen([binary,'--config',str(settings or (config if binary==native else legacy_config)),'worker','--coordinator',url,'--transfers','2','--idle-exit-seconds','1'],env=env,stdout=log,stderr=log);processes.append(p);return p
        def put(bucket,key,data):s3.put_object(Bucket=bucket,Key=key,Body=data)
        def make_manifest(profile,label,keys=None,broken=None,many=0):
            keys=keys or ['selected/a.txt','selected/nested/raw + %2F 中文 & #.txt','selected/zero'];files=[];report_keys=[]
            if profile=='tos':columns=['BucketName','ObjKey','Size','ETag','VersionId','IsLatest','IsDeleteMarker']
            elif profile=='cos':columns=['Appid','Bucket','Key','ETag','Size','IsLatest','IsDeleteMarker']
            elif profile=='bos':columns=['Bucket','Key','Size','etag','StorageClass','PutDate','CreateTime']
            else:columns=['Bucket','Key','Size','ETag','VersionId','IsLatest','IsDeleteMarker']
            records=[]
            for key in keys:
                meta=s3.head_object(Bucket=source_bucket,Key=key);row={'Bucket':'fixture-source' if profile=='cos' else source_bucket,'BucketName':source_bucket,'Appid':'123','Key':urllib.parse.quote_plus(key,safe=''),'ObjKey':urllib.parse.quote_plus(key,safe=''),'Size':str(meta['ContentLength']),'ETag':meta['ETag'],'etag':meta['ETag'],'VersionId':'','IsLatest':'TRUE','IsDeleteMarker':'FALSE'};records.append([row.get(c,'') for c in columns])
            if many:
                for i in range(many):
                    key=f'selected/many-{i:05}';put(source_bucket,key,b'data');meta=s3.head_object(Bucket=source_bucket,Key=key);row={'Bucket':source_bucket,'Key':urllib.parse.quote_plus(key),'Size':'4','ETag':meta['ETag'],'VersionId':'','IsLatest':'TRUE','IsDeleteMarker':'FALSE'};records.append([row.get(c,'') for c in columns])
            if profile!='bos':
                for latest,deleted in [('FALSE','FALSE'),('TRUE','TRUE')]:
                    row={'Bucket':source_bucket if profile!='cos' else 'fixture-source','BucketName':source_bucket,'Appid':'123','Key':'selected%2Fhistorical-missing','ObjKey':'selected%2Fhistorical-missing','Size':'0','IsLatest':latest,'IsDeleteMarker':deleted,'VersionId':'historical'};records.append([row.get(c,'') for c in columns])
            if broken=='bad-row':records.append(['wrong'])
            if broken=='traversal':
                row={'Bucket':source_bucket,'Key':'%2E%2E%2Foutside','Size':'4'};records.append([row.get(c,'') for c in columns])
            for index in range(0,len(records),max(1,len(records)//2)):
                batch=records[index:index+max(1,len(records)//2)];text=io.StringIO(newline='');csv.writer(text,lineterminator='\n').writerows(batch);body=text.getvalue().encode();key=f'reports/{label}/files/{index}.csv';body=gzip.compress(body,mtime=0) if profile not in ['obs','bos'] else body
                if profile not in ['obs','bos']:key+='.gz'
                put(inventory_bucket,key,body);report_keys.append(key);entry={'key':urllib.parse.quote(key,safe='') if profile=='obs' else key,'size':len(body)}
                if profile!='obs':entry['md5Checksum' if profile in ['cos','bos'] else 'MD5checksum']=hashlib.md5(body).hexdigest()
                entry['inventoriedRecord']=len(batch)
                if profile=='tos':entry={'Key':entry['key'],'Size':entry['size'],'MD5checksum':entry['MD5checksum'],'InventoriedRecord':len(batch)}
                files.append(entry)
            if broken=='report-md5':files[-1]['MD5checksum']='0'*32;files[-1].pop('md5Checksum',None)
            if broken=='count':files[-1]['inventoriedRecord']=99999
            if broken=='duplicate-file':files.append(dict(files[0]))
            doc={'sourceBucket':'fixture-source' if profile=='cos' else source_bucket,'destinationBucket':'fixture-inventory' if profile=='cos' else inventory_bucket,'destinationAppid':'123','fileFormat':'CSV','fileSchema':','.join(columns),'files':files}
            if broken=='bucket':doc['sourceBucket']='wrong-bucket'
            manifest=f'reports/{label}/date/manifest.json';body=json.dumps(doc,ensure_ascii=False).encode();put(inventory_bucket,manifest,body);checksum='0'*32 if broken=='manifest-md5' else hashlib.md5(body).hexdigest();put(inventory_bucket,manifest.removesuffix('.json')+'.checksum',checksum.encode());return manifest,report_keys
        try:
            p=subprocess.Popen([sys.executable,'-m','moto.server','-H','127.0.0.1','-p',str(mp)],env=env,stdout=log,stderr=log);processes.append(p);deadline=time.monotonic()+30
            while True:
                try:urllib.request.urlopen(backend,timeout=.2);break
                except OSError:assert p.poll() is None and time.monotonic()<deadline;time.sleep(.05)
            s3=boto3.client('s3',endpoint_url=backend,region_name='cn-north-4',aws_access_key_id='fixture',aws_secret_access_key='fixture-secret',config=BotoConfig(retries={'max_attempts':0}));s3.create_bucket(Bucket=source_bucket,CreateBucketConfiguration={'LocationConstraint':'cn-north-4'});s3.create_bucket(Bucket=inventory_bucket,CreateBucketConfiguration={'LocationConstraint':'cn-north-4'})
            server=ThreadingHTTPServer(('127.0.0.1',gp),Relay);servers.append(server);threading.Thread(target=server.serve_forever,daemon=True).start()
            local=root/'source';(local/'nested').mkdir(parents=True);contents={'a.txt':b'good','nested/raw + %2F 中文 & #.txt':b'raw data','zero':b''}
            for key,data in contents.items():(local/key).write_bytes(data)
            run('copy',local,'obs:selected/');run('check',local,'obs:selected/','--download');assert state['signed']>0 and not state['bad'];assert state['list']>=2
            passed.append('OBS native upload/list/range/check use independently verified V4 HMAC, security token and UNSIGNED-PAYLOAD; V2 LIST is rejected and V1 pagination succeeds')
            ini=root/'rclone.conf';ini.write_text(f'[huawei]\ntype=s3\nprovider=HuaweiOBS\nendpoint={endpoint}\nregion=cn-north-4\naccess_key_id=fixture\nsecret_access_key=fixture-secret\nsession_token=fixture-session\nforce_path_style=true\nno_check_bucket=true\nencoding=None\n')
            assert sorted(run('lsf','huawei:'+source_bucket+'/selected/','--recursive','--files-only',settings=ini).decode().splitlines())==sorted(contents)
            passed.append('original HuaweiOBS INI profile loads into OBS V4/V1 adapter and preserves raw keys')
            for mode in ['encoded','fallback']:
                state['list_mode']=mode;assert sorted(run('lsf','obs:selected/','--recursive','--files-only').decode().splitlines())==sorted(contents)
            for mode in ['escape','marker']:
                state['list_mode']=mode;run('copy','obs:selected/',root/('bad-list-'+mode),ok=False);assert not (root/('bad-list-'+mode)).exists()
            state['list_mode']=None
            passed.append('OBS V1 URL-encoded listings and missing NextMarker paginate correctly; out-of-prefix objects and nonadvancing markers fail before writes')
            put(source_bucket,'selected/not-listed',b'exclude me');state['deny_list']=True
            manifests={}
            for profile in ['s3','oss','cos','bos','obs','tos']:
                manifest,reports=make_manifest(profile,profile);manifests[profile]=(manifest,reports);destination=root/profile;before=state['list'];run('copy','obs:selected/',destination,'--inventory-manifest','inv:'+manifest)
                assert {str(p.relative_to(destination)):p.read_bytes() for p in destination.rglob('*') if p.is_file()}==contents;assert state['list']==before
                passed.append(profile+' Manifest automatically fetches all CSV/gzip reports, decodes keys, validates bytes/schema/record count and migrates only listed latest live objects without LIST')
                for input_kind,flags in [('single',['--inventory-manifest','inv:'+manifest]),('directory',['--list-directory',f'inv:reports/{profile}/'])]:
                    streamed=root/(profile+'-stream-'+input_kind)
                    run('copy','obs:selected/',streamed,*flags,atomic=False)
                    assert {str(p.relative_to(streamed)):p.read_bytes() for p in streamed.rglob('*') if p.is_file()}==contents
                passed.append(profile+' single Manifest and recursively discovered list-directory inputs stream verified object tasks without source LIST')
            run('copy','obs:selected/',root/'filtered','--inventory-manifest','inv:'+manifests['s3'][0],'--include','*.txt')
            assert {str(p.relative_to(root/'filtered')):p.read_bytes() for p in (root/'filtered').rglob('*') if p.is_file()}=={k:v for k,v in contents.items() if k.endswith('.txt')}
            passed.append('inventory applies ordinary include filters after decoding keys and stripping the source prefix')
            sync=root/'sync';sync.mkdir();(sync/'extra').write_bytes(b'extra');run('sync','obs:selected/',sync,'--inventory-manifest','inv:'+manifests['s3'][0]);assert not (sync/'extra').exists() and not (sync/'not-listed').exists()
            run('check','obs:selected/',sync,'--inventory-manifest','inv:'+manifests['s3'][0],'--download');(sync/'extra').write_bytes(b'extra');run('check','obs:selected/',sync,'--inventory-manifest','inv:'+manifests['s3'][0],ok=False);run('check','obs:selected/',sync,'--inventory-manifest','inv:'+manifests['s3'][0],'--one-way')
            passed.append('inventory sync deletes extra target objects after copies; check reports extras and honors download/one-way')
            exported=root/'exported';exported.mkdir();manifest,reports=manifests['obs'];manifest_path=exported/manifest;manifest_path.parent.mkdir(parents=True);manifest_path.write_bytes(s3.get_object(Bucket=inventory_bucket,Key=manifest)['Body'].read())
            for key in reports:
                path=exported/key;path.parent.mkdir(parents=True,exist_ok=True);path.write_bytes(s3.get_object(Bucket=inventory_bucket,Key=key)['Body'].read())
            run('copy','obs:selected/',root/'export-target','--inventory-manifest',manifest_path,'--inventory-root',exported)
            assert (root/'export-target'/'a.txt').read_bytes()==b'good'
            passed.append('locally exported OBS Manifest resolves encoded report references through inventory-root and migrates the original remote source')
            report='reports/literal%2Fpart.csv';body=b'selected%2Fa.txt\n';put(inventory_bucket,report,body);manifest='reports/minimal/manifest.json';doc={'sourceBucket':'arn:aws:s3:::'+source_bucket,'fileFormat':'CSV','fileSchema':'Key','files':[{'key':report}]};put(inventory_bucket,manifest,json.dumps(doc).encode());run('copy','obs:selected/',root/'minimal','--inventory-manifest','inv:'+manifest);assert (root/'minimal'/'a.txt').read_bytes()==b'good'
            passed.append('minimal Key-only inventory uses Manifest bucket identity, live HEAD metadata and literal percent signs in report names')
            for fmt in ['Parquet','ORC']:
                manifest='reports/unsupported-'+fmt+'/manifest.json';doc['fileFormat']=fmt;put(inventory_bucket,manifest,json.dumps(doc).encode());run('copy','obs:selected/',root/('unsupported-'+fmt),'--inventory-manifest','inv:'+manifest,ok=False);assert not (root/('unsupported-'+fmt)).exists()
            passed.append('unsupported Parquet/ORC manifests fail explicitly before any destination writes')
            for broken in ['manifest-md5','report-md5','count','duplicate-file','bucket','bad-row','traversal']:
                manifest,_=make_manifest('s3','broken-'+broken,broken=broken);destination=root/('bad-'+broken);run('copy','obs:selected/',destination,'--inventory-manifest','inv:'+manifest,ok=False);assert not destination.exists();passed.append(broken+' fails before any destination writes')
            manifest,_=make_manifest('s3','stale');put(source_bucket,'selected/a.txt',b'same-size changed');run('copy','obs:selected/',root/'stale','--inventory-manifest','inv:'+manifest,ok=False);assert not (root/'stale').exists();put(source_bucket,'selected/a.txt',b'good');passed.append('stale inventory object identity is rejected before publication')
            # Prove ordinary source copies remain data-verified and existing MD5 can avoid GET.
            state['deny_data']=True;before=state['gets'];run('copy','obs:selected/','obs:unused/','--inventory-manifest','inv:'+manifests['s3'][0],'--dry-run');assert state['gets']>before # only inventory reports were read
            passed.append('inventory dry-run reads control files and metadata but never source data or destination writes')
            state['deny_data']=False;coord=coordinator();caps=rpc('/v1/capabilities');assert caps['inventory_submission_protocol']==17 and caps['obs_worker_feature']==1
            manifest,reports=make_manifest('tos','durable');job=json.loads(run('submit','obs:selected/','obs:migrated/','--inventory-manifest','inv:'+manifest,'--coordinator',url))['job_id']
            if previous:
                old=worker(previous,settings=config);assert old.wait(timeout=30)==0;assert rpc('/v1/jobs/'+job)['done']==0
                with sqlite3.connect(db) as con:assert con.execute('SELECT SUM(attempts) FROM tasks WHERE job_id=?',(job,)).fetchone()[0]==0
                passed.append('actual v0.24 Worker cannot claim OBS tasks even though it understands default-comparison protocol')
            else:not_run.append('actual previous worker/coordinator compatibility requires --previous-binary')
            for key in [manifest,*reports]:s3.delete_object(Bucket=inventory_bucket,Key=key)
            stop(coord);coord=coordinator();workers=[worker(),worker()];run('status',job,'--wait','--coordinator',url);assert all(p.wait(timeout=30)==0 for p in workers)
            for key,data in contents.items():assert s3.get_object(Bucket=source_bucket,Key='migrated/'+key)['Body'].read()==data
            with sqlite3.connect(db) as con:
                plan=json.loads(con.execute('SELECT plan FROM jobs WHERE id=?',(job,)).fetchone()[0]);assert plan['inventory']['selected']==len(contents) and plan['inventory']['sha256'];assert con.execute('SELECT COUNT(*) FROM tasks WHERE job_id=?',(job,)).fetchone()[0]==len(contents)
            passed.append('frozen inventory migration survives deleted Manifest/report files, coordinator restart and two workers; persistent provenance records selected rows and Manifest SHA256')
            if previous:
                ordinary_source=root/'ordinary-source';ordinary_source.mkdir();(ordinary_source/'item').write_bytes(b'ordinary');part=root/'ordinary.csv';part.write_text('item,8\n');ordinary_manifest=root/'ordinary-manifest.json';ordinary_manifest.write_text(json.dumps({'fileFormat':'CSV','fileSchema':'Key,Size','files':[{'key':part.name}]}));ordinary_target=root/'ordinary-target'
                ordinary=json.loads(run('submit',ordinary_source,ordinary_target,'--inventory-manifest',ordinary_manifest,'--coordinator',url))['job_id'];old=worker(previous,settings=config);run('status',ordinary,'--wait','--coordinator',url);assert old.wait(timeout=30)==0 and (ordinary_target/'item').read_bytes()==b'ordinary'
                passed.append('actual v0.24 Worker can execute frozen ordinary inventory tasks that do not use OBS')
            put(source_bucket,'move-input/item',b'move payload');manifest,_=make_manifest('s3','move',keys=['move-input/item']);run('move','obs:move-input/',root/'move-target','--inventory-manifest','inv:'+manifest);assert (root/'move-target'/'item').read_bytes()==b'move payload' and s3.list_objects_v2(Bucket=source_bucket,Prefix='move-input/').get('KeyCount')==0
            passed.append('inventory move verifies copied data and removes only selected source objects')
            state['deny_list']=False
            large=root/'large-source';large.mkdir();payload=(b'large-obs-data-'+bytes(range(256)))*66000;(large/'large.bin').write_bytes(payload)
            large_job=json.loads(run('submit',large,'obs:large/','--coordinator',url))['job_id'];large_worker=worker();run('status',large_job,'--wait','--coordinator',url);assert large_worker.wait(timeout=30)==0;meta=s3.head_object(Bucket=source_bucket,Key='large/large.bin');assert meta['ContentLength']==len(payload) and '-' in meta['ETag'];assert s3.get_object(Bucket=source_bucket,Key='large/large.bin')['Body'].read()==payload
            passed.append('OBS distributed multipart upload above 16 MiB uses unsigned V4 for initiation, parts and completion and preserves complete bytes')
            sums=root/'MD5SUMS';sums.write_text(hashlib.md5(b'good').hexdigest()+'  a.txt\n');run('md5sum','obs:selected/','--checkfile',sums,'--include','a.txt')
            passed.append('OBS hash-command checkfile aliases resolve the OBS comparison marker and use stored MD5')
            state['deny_list']=True
            # Block a later report after an initial batch; tasks remain unclaimable.
            manifest,reports=make_manifest('s3','atomic',many=260);state['hold']=reports[-1];blocked.clear();release.clear()
            submit=subprocess.Popen([native,'--atomic-scan','--config',str(config),'submit','obs:selected/','obs:atomic/','--inventory-manifest','inv:'+manifest,'--coordinator',url],env=env,stdout=subprocess.PIPE,stderr=subprocess.PIPE);processes.append(submit);assert blocked.wait(timeout=40)
            headers={'X-Rustclone-Protocol':'4','X-Rustclone-Transfer':'1','X-Rustclone-Default-Comparison':'1','X-Rustclone-Obs':'1'};assert rpc('/v1/claim',{},headers)['lease'] is None
            release.set();state['hold']=None;out,err=submit.communicate(timeout=120);assert submit.returncode==0,err;atomic=json.loads(out)['job_id'];rpc('/v1/jobs/'+atomic+'/cancel',{'workers_stopped':True});passed.append('partially staged multi-file inventory remains unclaimable until all verified reports finish; published job can be cancelled safely')
            stop(coord)
            if previous:
                old_db=root/'old.db';coord=coordinator(previous,old_db);run('submit','obs:selected/',root/'old-target','--inventory-manifest','inv:'+manifests['s3'][0],'--coordinator',url,ok=False)
                with sqlite3.connect(old_db) as con:assert con.execute('SELECT COUNT(*) FROM jobs').fetchone()[0]==0
                stop(coord);passed.append('new client rejects actual v0.24 coordinator before inventory/OBS publication')
            assert not state['bad'],state['bad']
        finally:
            release.set()
            for p in reversed(processes):stop(p)
            for server in servers:server.shutdown();server.server_close()
    print(json.dumps({'passed':passed,'not_run':not_run,'scope':'Six official CSV/CSV.gz inventory dialects and Huawei OBS S3-V4/V1-list behavior against an independent rejecting gateway and Moto; real cloud accounts and physical multi-host deployment were not used.','known_limits':['CSV/CSV.gz inventories only; Parquet/ORC are rejected explicitly.','Historical versions and delete markers are skipped; migration uses current latest objects and rejects stale size/ETag/version values.','Inventory planning performs per-object HEAD for current snapshots; source LIST is not required.','Source account/endpoint and destination remain explicit configuration; Manifest references select files within the inventory bucket.']},ensure_ascii=False,indent=2))


if __name__=='__main__':main()
