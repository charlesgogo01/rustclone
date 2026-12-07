#!/usr/bin/env python3
"""SUM parsing and checksum/checkfile parity, gated S3 hashes and distributed recovery."""
import argparse,hashlib,json,os,sqlite3,subprocess,sys,tempfile,threading,time,urllib.error,urllib.parse,urllib.request
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from pathlib import Path
from comparison_e2e import port,stop


def main():
    ap=argparse.ArgumentParser();ap.add_argument('--binary',required=True);ap.add_argument('--rclone',required=True);ap.add_argument('--previous-binary');args=ap.parse_args()
    native=str(Path(args.binary).resolve());reference=str(Path(args.rclone).resolve());previous=str(Path(args.previous_binary).resolve()) if args.previous_binary else None
    if previous:assert subprocess.check_output([previous,'--version'],text=True).strip()=='rustclone 0.21.0'
    import boto3
    from botocore.config import Config as BotoConfig
    env={k:v for k,v in os.environ.items() if not k.startswith(('RCLONE_','AWS_'))};env.update(RUSTCLONE_RCLONE_BIN='/must-not-run-rclone',RUSTCLONE_CLUSTER_TOKEN='checksum-fixture-cluster-token',SUM_AK='fixture',SUM_SK='fixture-secret')
    passed=[];not_run=[];processes=[];servers=[]
    with tempfile.TemporaryDirectory(prefix='checksum-e2e-') as tmp,open(Path(tmp)/'services.log','w') as log:
        root=Path(tmp);config=root/'native.toml';rc=root/'rclone.conf';moto_port,gate_port,coord_port=port(),port(),port();moto_url,endpoint,url=[f'http://127.0.0.1:{p}' for p in [moto_port,gate_port,coord_port]];db=root/'queue.db'
        config.write_text(f'[remotes.objects]\nkind="s3"\nendpoint="{endpoint}"\nregion="us-east-1"\nbucket="sum-fixture"\naccess_key_env="SUM_AK"\nsecret_key_env="SUM_SK"\nallow_http=true\n')
        rc.write_text(f'[objects]\ntype=s3\nprovider=Other\nendpoint={endpoint}\nregion=us-east-1\naccess_key_id=fixture\nsecret_access_key=fixture-secret\nforce_path_style=true\nno_check_bucket=true\n')
        def run(*argv,binary=native,ok=None,settings=None,extra_env=None):
            result=subprocess.run([binary,'--config',str(settings or (rc if binary==reference else config)),*map(str,argv)],env=dict(env,**(extra_env or {})),capture_output=True,timeout=240)
            if ok is not None:assert (result.returncode==0)==ok,(argv,result.returncode,result.stderr.decode(errors='replace'),(root/'services.log').read_text()[-1200:])
            return result
        def remote(key,binary=native):return 'objects:'+('sum-fixture/' if binary==reference else '')+key
        def argv(form,algorithm,source,target):return ['checksum',algorithm,source,target] if form=='checksum' else ['check',source,target,'--checkfile',algorithm]
        def parity(label,source,target,algorithm='md5',form='checksum',flags=None,go_source=None,go_target=None):
            flags=flags or [];a=run(*argv(form,algorithm,source,target),*flags,'--combined','-');b=run(*argv(form,algorithm,go_source or source,go_target or target),*flags,'--combined','-',binary=reference)
            assert (a.returncode==0)==(b.returncode==0) and sorted(a.stdout.splitlines())==sorted(b.stdout.splitlines()),(label,a.returncode,a.stdout,a.stderr,b.returncode,b.stdout,b.stderr)
            passed.append(label);return a
        def rpc(path,data=None,headers=None):
            req=urllib.request.Request(url+path,data=json.dumps(data).encode() if data is not None else None,headers={'Authorization':'Bearer '+env['RUSTCLONE_CLUSTER_TOKEN'],'Content-Type':'application/json',**(headers or {})})
            return json.load(urllib.request.urlopen(req,timeout=30))
        def coordinator(binary=native):
            q=subprocess.Popen([binary,'--config',str(config),'serve','--listen',f'127.0.0.1:{coord_port}','--db',str(db),'--lease-seconds','1','--max-attempts','1'],env=env,stdout=log,stderr=log);processes.append(q);end=time.monotonic()+20
            while True:
                try:urllib.request.urlopen(url+'/v1/capabilities',timeout=.2)
                except urllib.error.HTTPError as e:
                    if e.code==401:return q
                except OSError:pass
                assert q.poll() is None and time.monotonic()<end;time.sleep(.05)
        def worker(binary=native,idle=False):
            argv=[binary,'--config',str(config),'worker','--coordinator',url,'--transfers','2']
            if idle:argv+=['--idle-exit-seconds','1']
            q=subprocess.Popen(argv,env=env,stdout=log,stderr=log);processes.append(q);return q
        try:
            target=root/'target';(target/'deep').mkdir(parents=True)
            for key,data in [('file',b'good'),('bad',b'evil'),('extra',b'extra'),(' leading * 中文 %2F ',b'good'),('deep/nested',b'good')]: (target/key).write_bytes(data)
            sums=root/'SUMS'
            for algorithm in ['md5','sha1','sha256']:
                digest=getattr(hashlib,algorithm)(b'good').hexdigest();sums.write_text(''.join(f'{digest.upper()}  {key}\n' for key in ['file','bad','missing',' leading * 中文 %2F ','deep/nested']))
                for form in ['checksum','check']:
                    for flags in [[],['--download'],['--one-way'],['--size-only'],['--include','file'],['--min-size','10B'],['--max-depth','1']]:
                        parity(f'{form} {algorithm} reports/options agree: {flags}',sums,target,algorithm,form,flags)
            good=hashlib.md5(b'good').hexdigest();tiny=root/'tiny';tiny.mkdir();(tiny/'file').write_bytes(b'good')
            cases={'empty':b'','malformed':b'# comment\nincorrect\n','one-space':f'{good} file\n'.encode(),'binary':f'{good} *file\n'.encode(),'uppercase':f'{good.upper()}  file\n'.encode(),'first-wins-match':f'{good}  file\nwrong  file\n'.encode(),'first-wins-differ':f'wrong  file\n{good}  file\n'.encode(),'crlf':f'{good}  file\r\n'.encode(),'no-final-newline':f'{good}  file'.encode(),'unterminated-cr':f'{good}  file\r'.encode(),'unsafe-parent':f'{good}  ../outside\n'.encode(),'absolute':f'{good}  /outside\n'.encode(),'nonhex':b'not-a-hex-digest  file\n','bom':('\ufeff'+good+'  file\n').encode(),'tab-delimiter':f'{good}\t*file\n'.encode(),'long-fragment':(good+'  '+'x'*5000+'\n').encode(),'cr-boundary':(good+'  '+'x'*(4095-34)+'\r\n').encode()}
            for name,data in cases.items():
                sums.write_bytes(data);parity('SUM parser '+name,sums,tiny)
            (tiny/'é').write_bytes(b'good');sums.write_text(f'{good}  e\u0301\n');parity('SUM NFC filename normalization',sums,tiny,flags=['--one-way'])
            sums.write_text(f'{good}  file\n');parity('one-way SUM ignores unlisted destination names',sums,tiny,flags=['--one-way'])
            inside=tiny/'SUMS';inside.write_text(f'{good}  file\n');parity('SUM file may be inside the destination tree',inside,tiny,flags=['--one-way']);inside.unlink()
            bridge_root=root/'bridge';(bridge_root/'data').mkdir(parents=True);(bridge_root/'sums').mkdir();(bridge_root/'data/file').write_bytes(b'good')
            legacy=root/'legacy.conf';legacy.write_text('[disk]\ntype=local\n');mixed=root/'mixed.toml';mixed.write_text(f'rclone_config={json.dumps(str(legacy))}\n[bridges.legacy]\npath={json.dumps("disk:"+str(bridge_root))}\n')
            for algorithm in ['md5','sha1','sha256']:
                text=getattr(hashlib,algorithm)(b'good').hexdigest()+'  file\n';sums.write_text(text);(bridge_root/'sums/SUMS').write_text(text)
                go=run('checksum',algorithm,sums,'disk:'+str(bridge_root/'data'),'--combined','-',binary=reference,settings=legacy,ok=True).stdout
                for sum_source,label in [(sums,'local SUM'),('legacy:sums/SUMS','bridged SUM')]:
                    result=run('checksum',algorithm,sum_source,'legacy:data','--combined','-',settings=mixed,extra_env={'RUSTCLONE_RCLONE_BIN':reference},ok=True)
                    assert result.stdout==go==b'= file\n'
                    passed.append(f'{label} to explicit bridge {algorithm}: actual upstream metadata hash and source streaming agree')
            # Independent object server; object data GETs can be denied while HEAD/list remain available.
            moto=subprocess.Popen([sys.executable,'-m','moto.server','-H','127.0.0.1','-p',str(moto_port)],env=env,stdout=log,stderr=log);processes.append(moto);end=time.monotonic()+30
            while True:
                try:urllib.request.urlopen(moto_url,timeout=.2);break
                except OSError:assert moto.poll() is None and time.monotonic()<end;time.sleep(.05)
            gate={'deny':True,'gets':0,'sum_gets':0}
            class Relay(BaseHTTPRequestHandler):
                def log_message(self,*args):pass
                def request(self):
                    parsed=urllib.parse.urlsplit(self.path);key=urllib.parse.unquote(parsed.path).removeprefix('/sum-fixture/')
                    if self.command=='GET' and parsed.path.startswith('/sum-fixture/') and key:
                        if key.startswith('sums/'):gate['sum_gets']+=1
                        else:
                            gate['gets']+=1
                            if gate['deny']:self.send_response(403);self.send_header('Content-Length','0');self.end_headers();return
                    request=urllib.request.Request(moto_url+self.path,headers={k:v for k,v in self.headers.items() if k.lower() not in ('host','connection')},method=self.command)
                    try:r=urllib.request.urlopen(request,timeout=30)
                    except urllib.error.HTTPError as e:r=e
                    data=r.read();self.send_response(r.status)
                    for k,v in r.headers.items():
                        if k.lower() not in ('server','date','connection','transfer-encoding','content-length'):self.send_header(k,v)
                    self.send_header('Content-Length',r.headers.get('Content-Length','0') if self.command=='HEAD' else str(len(data)));self.end_headers()
                    if self.command!='HEAD':self.wfile.write(data)
                do_GET=do_HEAD=request
            server=ThreadingHTTPServer(('127.0.0.1',gate_port),Relay);servers.append(server);threading.Thread(target=server.serve_forever,daemon=True).start()
            s3=boto3.client('s3',endpoint_url=moto_url,region_name='us-east-1',aws_access_key_id='fixture',aws_secret_access_key='fixture-secret',config=BotoConfig(s3={'addressing_style':'path'}));s3.create_bucket(Bucket='sum-fixture')
            def put(key,data):s3.put_object(Bucket='sum-fixture',Key=key,Body=data)
            put('data/file',b'good');put('bad/file',b'evil');put('sums/MD5SUMS',f'{good}  file\n'.encode());sums.write_text(f'{good}  file\n')
            upload=s3.create_multipart_upload(Bucket='sum-fixture',Key='multipart/file')['UploadId'];part=s3.upload_part(Bucket='sum-fixture',Key='multipart/file',UploadId=upload,PartNumber=1,Body=b'evil');s3.complete_multipart_upload(Bucket='sum-fixture',Key='multipart/file',UploadId=upload,MultipartUpload={'Parts':[{'PartNumber':1,'ETag':part['ETag']}]})
            for prefix in ['data','bad','multipart']:
                before=gate['gets'];parity('S3 default MD5 '+prefix+' forbids object downloads',sums,remote(prefix),go_target=remote(prefix,reference));assert gate['gets']==before
            before=gate['sum_gets'];parity('remote SUM source is read once per planner; destination data remains unread',remote('sums/MD5SUMS'),remote('data'),go_source=remote('sums/MD5SUMS',reference),go_target=remote('data',reference));assert gate['sum_gets']-before==2
            for algorithm in ['sha1','sha256']:
                sums.write_text(f'{getattr(hashlib,algorithm)(b"good").hexdigest()}  file\n');before=gate['gets'];parity('S3 unsupported stored '+algorithm+' rejects instead of downloading',sums,remote('data'),algorithm,go_target=remote('data',reference));assert gate['gets']==before
                gate['deny']=False;before=gate['gets'];parity('S3 download '+algorithm+' hashes real bytes',sums,remote('data'),algorithm,flags=['--download'],go_target=remote('data',reference));assert gate['gets']>before;gate['deny']=True
            sums.write_text(f'{good}  file\n');gate['deny']=False;before=gate['gets'];parity('download detects content mismatch hidden by missing multipart MD5',sums,remote('multipart'),flags=['--download'],go_target=remote('multipart',reference));assert gate['gets']>before;gate['deny']=True
            if previous:
                coord=coordinator(previous);run('submit',sums,remote('data'),'--mode','check','--checkfile','md5','--coordinator',url,ok=False)
                with sqlite3.connect(db) as c:assert c.execute('SELECT COUNT(*) FROM jobs').fetchone()[0]==0
                stop(coord);passed.append('actual v0.21 coordinator is rejected before SUM jobs are submitted')
            else:not_run.append('actual v0.21 client/coordinator/Worker compatibility')
            coord=coordinator();job=json.loads(run('submit',remote('sums/MD5SUMS'),remote('data'),'--mode','check','--checkfile','md5','--coordinator',url,ok=True).stdout)['job_id']
            assert rpc('/v1/claim',{},headers={'X-Rustclone-Protocol':'4','X-Rustclone-Transfer':'1','X-Rustclone-Check':'1','X-Rustclone-Check-Reports':'1'})['lease'] is None
            if previous:
                old_src=root/'old-src';old_dst=root/'old-dst';old_src.mkdir();old_dst.mkdir();(old_src/'file').write_bytes(b'good');(old_dst/'file').write_bytes(b'good');old_job=json.loads(run('submit',old_src,old_dst,'--mode','check','--coordinator',url,binary=previous,ok=True).stdout)['job_id'];old_worker=worker(previous,True);assert old_worker.wait(timeout=10)==0;assert rpc('/v1/jobs/'+old_job)['state']=='succeeded'
                passed.append('actual v0.21 client/Worker completes ordinary structured checks but cannot claim SUM tasks')
            s3.delete_object(Bucket='sum-fixture',Key='sums/MD5SUMS');before=gate['sum_gets'];stop(coord);coord=coordinator();workers=[worker(),worker()];report=root/'distributed'
            status=json.loads(run('status',job,'--wait','--combined',report,'--coordinator',url,ok=True).stdout);assert status['state']=='succeeded' and report.read_text()=='= file\n' and gate['sum_gets']==before
            for w in workers:stop(w)
            passed.append('SUM source can disappear after publication: restart and two Workers use frozen MD5 with no SUM/object downloads and export reports')
            # More than one manifest batch; failure retry refreshes destination snapshots only.
            many=root/'many';many.mkdir();many_sums=root/'many-sums';text=''
            for n in range(260):
                name=f'file-{n:03}';text+=f'{good}  {name}\n'
                if n!=0:(many/name).write_bytes(b'evil' if n==1 else b'good')
            many_sums.write_text(text);job=json.loads(run('submit',many_sums,many,'--mode','check','--checkfile','md5','--coordinator',url,ok=True).stdout)['job_id'];many_sums.unlink();workers=[worker(),worker()]
            status=json.loads(run('status',job,'--wait','--coordinator',url,ok=False).stdout);assert (status['done'],status['failed'])==(258,2),status
            for w in workers:stop(w)
            for n in [0,1]:(many/f'file-{n:03}').write_bytes(b'good')
            run('retry',job,'--coordinator',url,ok=True);stop(coord);coord=coordinator();workers=[worker(),worker()]
            status=json.loads(run('status',job,'--wait','--combined',report,'--coordinator',url,ok=True).stdout);assert status['state']=='succeeded' and len(report.read_text().splitlines())==260 and all(line.startswith('= ') for line in report.read_text().splitlines())
            passed.append('260 persisted SUM tasks preserve expected hashes across deleted input, failures, explicit retry and restart; repaired target snapshots are refreshed')
        finally:
            for q in reversed(processes):stop(q)
            for server in servers:server.shutdown();server.server_close()
    print(json.dumps({'passed':passed,'not_run':not_run,'reference':'actual Rclone v1.76.0','scope':'MD5/SHA1/SHA256 SUM checks on local, S3 and explicit bridges; gated independent Moto; actual coordinators/Workers; literal normalized SUM values frozen before task activation','known_limits':['UTF-8 SUM text only; native control-character path encoding, provider-specific hashes and exact warning/exit/statistics text remain incomplete']},ensure_ascii=False,indent=2))


if __name__=='__main__':main()
