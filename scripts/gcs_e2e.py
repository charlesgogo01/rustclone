#!/usr/bin/env python3
"""GCS JSON API against fake-gcs-server and independent Google Python SDK."""
import argparse
import base64
from concurrent.futures import ThreadPoolExecutor
import gzip
import hashlib
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
import json
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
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


def main():
    parser=argparse.ArgumentParser();parser.add_argument('--binary',default='target/debug/rustclone');parser.add_argument('--fake-gcs-server',required=True);parser.add_argument('--rclone',required=True);parser.add_argument('--contract-only',action='store_true');args=parser.parse_args()
    from google.cloud import storage
    from google.auth.credentials import AnonymousCredentials
    from cryptography.hazmat.primitives.asymmetric import rsa,padding
    from cryptography.hazmat.primitives import serialization,hashes
    native=str(Path(args.binary).resolve());reference=str(Path(args.rclone).resolve());server_binary=str(Path(args.fake_gcs_server).resolve());passed=[];processes=[]
    with tempfile.TemporaryDirectory(prefix='native-gcs-') as temporary:
        root=Path(temporary);data_port=port();gateway_port=port();endpoint=f'http://127.0.0.1:{data_port}';gateway=f'http://127.0.0.1:{gateway_port}'
        env={k:v for k,v in os.environ.items() if not k.startswith(('RCLONE_','GOOGLE_','GCS_'))}
        env.update(RUSTCLONE_RCLONE_BIN=str(root/'must-not-run-rclone'),RUSTCLONE_CLUSTER_TOKEN='gcs-loopback-cluster-token')
        log=(root/'services.log').open('w');server=subprocess.Popen([server_binary,'-scheme','http','-host','127.0.0.1','-port',str(data_port),'-backend','memory','-external-url',gateway,'-public-host',f'127.0.0.1:{gateway_port}'],stdout=log,stderr=log);processes.append(server)
        client=storage.Client(project='fixture',credentials=AnonymousCredentials(),client_options={'api_endpoint':endpoint})
        rsa_key=rsa.generate_private_key(public_exponent=65537,key_size=2048)
        email='fixture@gcs-test.iam.gserviceaccount.com';static='gcs-static-fixture-token';auth={'tokens':set([static]),'exchanges':0,'requests':[],'ttl':3600,'jwt_errors':[]}
        class Gateway(BaseHTTPRequestHandler):
            protocol_version='HTTP/1.1'
            def log_message(self,*args):pass
            def handle(self):
                try:super().handle()
                except (ConnectionResetError,BrokenPipeError):pass
            def reply(self,status,body,headers=()):
                self.send_response(status)
                for k,v in headers:self.send_header(k,v)
                self.send_header('Content-Length',str(len(body)));self.end_headers();self.wfile.write(body)
            def handle_request(self):
                body=self.rfile.read(int(self.headers.get('Content-Length','0')))
                if self.path=='/token':
                    try:
                        fields=urllib.parse.parse_qs(body.decode());assert fields['grant_type']==['urn:ietf:params:oauth:grant-type:jwt-bearer']
                        encoded=fields['assertion'][0];head,payload,signature=encoded.split('.')
                        decode=lambda x:base64.urlsafe_b64decode(x+'='*(-len(x)%4))
                        assert json.loads(decode(head))['alg']=='RS256'
                        rsa_key.public_key().verify(decode(signature),(head+'.'+payload).encode(),padding.PKCS1v15(),hashes.SHA256())
                        claims=json.loads(decode(payload));assert claims['iss']==email and claims['aud']==gateway+'/token'
                        assert claims['scope']=='https://www.googleapis.com/auth/devstorage.read_write'
                        assert abs(time.time()-claims['iat'])<30 and claims['exp']>time.time()
                        auth['exchanges']+=1;token='gcs-refreshed-fixture-token-'+str(auth['exchanges']);auth['tokens'].add(token)
                        self.reply(200,json.dumps({'access_token':token,'expires_in':auth['ttl'],'token_type':'Bearer'}).encode(),[('Content-Type','application/json')]);return
                    except Exception as error:
                        auth['jwt_errors'].append(str(error));self.reply(400,b'invalid JWT');return
                authorization=self.headers.get('Authorization','');auth['requests'].append((self.command,self.path,authorization))
                if authorization and authorization.removeprefix('Bearer ') not in auth['tokens']:
                    self.reply(403,json.dumps({'error':{'code':403,'message':authorization}}).encode(),[('Content-Type','application/json')]);return
                # The emulator is not an IAM implementation: this gateway independently
                # verifies explicit tokens and service-account JWT exchanges on loopback.
                headers={k:v for k,v in self.headers.items() if k.lower() not in ('host','content-length','connection','authorization')}
                req=urllib.request.Request(endpoint+self.path,data=body if self.command in ('POST','PUT','PATCH') else None,headers=headers,method=self.command)
                try:response=urllib.request.urlopen(req,timeout=30)
                except urllib.error.HTTPError as error:response=error
                data=response.read();out_headers=[(k,v) for k,v in response.headers.items() if k.lower() not in ('content-length','transfer-encoding','connection','server','date')]
                self.reply(response.status,data,out_headers)
            do_GET=do_HEAD=do_POST=do_PUT=do_DELETE=do_PATCH=handle_request
        httpd=ThreadingHTTPServer(('127.0.0.1',gateway_port),Gateway);thread=threading.Thread(target=httpd.serve_forever,daemon=True);thread.start()
        try:
            deadline=time.monotonic()+20
            while True:
                try:client.create_bucket('first');break
                except Exception:
                    assert server.poll() is None and time.monotonic()<deadline,'GCS server readiness';time.sleep(.05)
            bucket=client.bucket('first');bucket.versioning_enabled=True;bucket.patch();client.create_bucket('second')
            config=root/'native.toml';config.write_text(f'''[services.blob]
kind="gcs"
bucket="first"
endpoint={json.dumps(gateway)}
anonymous=true
allow_http=true
[services.other]
kind="gcs"
bucket="second"
endpoint={json.dumps(gateway)}
anonymous=true
allow_http=true
''')
            def run(*argv,selected=config,extra_env=None,ok=True):
                result=subprocess.run([native,'--config',str(selected),*map(str,argv)],env=env if extra_env is None else dict(env,**extra_env),capture_output=True,timeout=180)
                assert (result.returncode==0)==ok,(argv,result.returncode,result.stderr.decode(errors='replace'),(root/'services.log').read_text()[-1800:])
                return result.stdout
            result=subprocess.run(['cargo','test','--locked','--test','gcs','--','--ignored','--nocapture'],env=dict(env,GCS_TEST_CONFIG=str(config)),capture_output=True,text=True,timeout=180)
            assert result.returncode==0,(result.stdout,result.stderr)
            passed.append('independent ObjectStore contract: resumable publication, abort, ordered parts, create-only, stale generation rejection, ranges, prior generation reads and idempotent deletion')
            if args.contract_only:print(json.dumps({'passed':passed},indent=2));return
            source=root/'source';(source/' folder ').mkdir(parents=True)
            fixtures={'zero':b'',' raw [1] %2F & #;.txt ':b'literal raw filename',' folder /中文 文件':b'hello\0world','large.bin':bytes(range(251))*45000}
            for key,value in fixtures.items():(source/key).write_bytes(value)
            run('copy',source,'blob:dry-run','--dry-run');assert not list(client.list_blobs('first',prefix='dry-run/'))
            run('copy',source,'blob:data','--transfers','3');run('check', '--download',source,'blob:data')
            for key,value in fixtures.items():assert bucket.blob('data/'+key).download_as_bytes()==value
            passed.append('native JSON resumable upload preserves raw UTF-8 names, leading/trailing spaces, percent sequences, zero bytes and objects larger than the 8 MiB transfer chunk')
            run('copy','blob:data/',root/'roundtrip');run('check', '--download',source,root/'roundtrip')
            run('copy','blob:data/','other:copied');run('check', '--download',source,'other:copied')
            assert run('cat','blob:data/large.bin','--offset','-6','--count','3')==fixtures['large.bin'][-6:-3]
            run('copyto','blob:data/large.bin','other:renamed/deep/file.bin')
            assert json.loads(run('size','blob:data/','--json'))['bytes']==sum(map(len,fixtures.values()))
            assert {v['Path'] for v in json.loads(run('lsjson','blob:data/','--recursive','--files-only'))}==set(fixtures)
            passed.append('native cross-bucket copy, renamed objects, ranges, JSON listing and size match independently read bytes')
            original=gzip.compress(b'raw stored compressed object'*100);blob=bucket.blob('compressed/object');blob.content_encoding='gzip';blob.upload_from_string(original)
            assert run('cat','blob:compressed/object')==original
            run('copyto','blob:compressed/object',root/'compressed-copy');assert (root/'compressed-copy').read_bytes()==original
            passed.append('stored gzip objects retain raw compressed bytes without client-side or service-side decompression')
            bucket.blob('data/extra').upload_from_string(b'extra')
            missing=root/'missing.toml';missing.write_text(config.read_text().replace('bucket="first"','bucket="absent"'))
            run('sync','blob:','other:copied',selected=missing,ok=False);assert client.bucket('second').blob('copied/large.bin').exists()
            run('sync',source,'blob:data');assert not bucket.blob('data/extra').exists()
            bucket.blob('filtered/keep.txt').upload_from_string(b'old');bucket.blob('filtered/leave.bin').upload_from_string(b'protected')
            filtered=root/'filtered';filtered.mkdir();(filtered/'keep.txt').write_bytes(b'new')
            run('sync',filtered,'blob:filtered','--include','*.txt');assert bucket.blob('filtered/leave.bin').exists()
            run('sync',filtered,'blob:filtered','--include','*.txt','--delete-excluded');assert not bucket.blob('filtered/leave.bin').exists()
            passed.append('sync preserves targets after source listing failure and protects excluded objects until delete-excluded is explicit')
            run('copyto',source/'zero','blob:move-source/raw %2F ');run('moveto','blob:move-source/raw %2F ','other:move-target/new name ')
            assert not bucket.blob('move-source/raw %2F ').exists() and client.bucket('second').blob('move-target/new name ').download_as_bytes()==b''
            passed.append('native cross-bucket move verifies destination before deleting the live source generation')
            ini=root/'rclone.conf';ini.write_text(f'[cloud]\ntype=google cloud storage\nanonymous=true\nendpoint={gateway}/storage/v1/\nno_check_bucket=true\nencoding=None\n[shortcut]\ntype=alias\nremote=cloud:first/data\n')
            def upstream(*argv,selected=ini,extra_env=None):
                result=subprocess.run([reference,'--config',str(selected),*map(str,argv)],env=env if extra_env is None else dict(env,**extra_env),capture_output=True,timeout=120)
                assert result.returncode==0,(result.stderr.decode(),auth['jwt_errors'])
                return result.stdout
            expected=upstream('ls','cloud:first/data/')
            assert sorted(run('ls','cloud:first/data/',selected=ini).splitlines())==sorted(expected.splitlines())
            run('copy','shortcut:','cloud:second/ini',selected=ini);run('check', '--download',source,'cloud:second/ini/',selected=ini)
            run('copy','shortcut:','cloud:first/data/sub','--dry-run',selected=ini,ok=False)
            for flags in [('--min-age','1y'),('--max-age','1y'),('--hash-filter','1/3'),('--hash-filter','2/3','--max-age','1y')]:
                assert sorted(run('ls','cloud:first/data/',*flags,selected=ini).splitlines())==sorted(upstream('ls','cloud:first/data/',*flags).splitlines())
            passed.append('native Rclone INI anonymous mode, multiple buckets, aliases, age/hash selection and raw listing agree with actual pinned Rclone')
            # Explicit token authentication and server-error echo redaction.
            token_ini=root/'token.conf';token_ini.write_text(ini.read_text().replace('anonymous=true',f'access_token={static}'))
            run('copyto',source/'zero','cloud:first/token-object',selected=token_ini)
            for binary in (native,reference):
                before=len(auth['requests']);subprocess.check_output([binary,'--config',str(token_ini),'ls','cloud:first/data/'],env=env,stderr=subprocess.PIPE)
                assert any(v[2]=='Bearer '+static for v in auth['requests'][before:])
            bad=token_ini.read_text().replace(static,'private-invalid-token');bad_ini=root/'bad.conf';bad_ini.write_text(bad)
            result=subprocess.run([native,'--config',str(bad_ini),'ls','cloud:first/data/'],env=env,capture_output=True);assert result.returncode and b'private-invalid-token' not in result.stderr
            passed.append('native static OAuth access tokens authenticate independently and errors omit server-echoed credentials; pinned upstream sends the same token')
            for binary in (native,reference):
                before=len(auth['requests']);subprocess.check_output([binary,'--config',str(token_ini),'ls','cloud:first/data/'],env=dict(env,RCLONE_GCS_ACCESS_TOKEN=static,RCLONE_CONFIG_CLOUD_ACCESS_TOKEN='must-be-overridden'),stderr=subprocess.PIPE)
                assert any(v[2]=='Bearer '+static for v in auth['requests'][before:])
            run('ls','cloud:first/data/',selected=bad_ini,extra_env={'RCLONE_CONFIG_CLOUD_ACCESS_TOKEN':static})
            passed.append('GCS backend and remote environment override precedence matches actual upstream, including backend flag-default precedence')
            account={'type':'service_account','project_id':'fixture','private_key_id':'fixture-key','private_key':rsa_key.private_bytes(serialization.Encoding.PEM,serialization.PrivateFormat.PKCS8,serialization.NoEncryption()).decode(),'client_email':email,'client_id':'123456789','auth_uri':'https://accounts.google.com/o/oauth2/auth','token_uri':gateway+'/token'}
            account_file=root/'account.json';account_file.write_text(json.dumps(account))
            service_ini=root/'service.conf';service_ini.write_text(ini.read_text().replace('anonymous=true',f'service_account_file={account_file}'))
            before=auth['exchanges'];run('copy',source,'cloud:first/service-account',selected=service_ini);run('check', '--download',source,'cloud:first/service-account',selected=service_ini)
            assert 0<auth['exchanges']-before<=4 and not auth['jwt_errors'],auth
            auth['ttl']=15;before=auth['exchanges'];run('copy',source,'cloud:first/refreshed-service-account',selected=service_ini)
            assert auth['exchanges']-before>4 and not auth['jwt_errors'],auth
            auth['ttl']=3600
            passed.append('service-account credentials are cached across file tasks and near-expiry tokens refresh through independently validated JWT exchanges')
            upstream('ls','cloud:first/data/',selected=service_ini)
            inline=root/'inline.conf';inline.write_text(service_ini.read_text().replace(f'service_account_file={account_file}',f'service_account_file={root/"absent.json"}\nservice_account_credentials={json.dumps(account)}'))
            run('ls','cloud:first/data/',selected=inline);upstream('ls','cloud:first/data/',selected=inline)
            passed.append('RSA service accounts exchange independently verified signed JWTs for bearer tokens; file and inline-over-file precedence agree with pinned upstream')
            ubla=root/'ubla.conf';ubla.write_text(ini.read_text().replace('anonymous=true','anonymous=true\nbucket_policy_only=true\nstorage_class=NEARLINE'))
            before=len(auth['requests']);run('copyto',source/'zero','cloud:first/nearline',selected=ubla)
            requests=auth['requests'][before:];assert any(v[0]=='POST' and 'predefinedAcl' not in v[1] for v in requests)
            blob=bucket.get_blob('nearline');assert blob.storage_class=='NEARLINE',blob._properties
            assert any('predefinedAcl=private' in v[1] for v in auth['requests'])
            passed.append('Rclone default private ACL is applied; bucket-policy-only omits object ACL and NEARLINE is independently visible')
            for option in ('env_auth=true','directory_markers=true','encoding=Slash','token=interactive-oauth-json'):
                unsupported=root/'unsupported.conf';unsupported.write_text(token_ini.read_text().split('[shortcut]')[0]+option+'\n')
                run('copyto',source/'zero','cloud:first/unsupported-must-fail',selected=unsupported,ok=False);assert not bucket.blob('unsupported-must-fail').exists()
            passed.append('unsupported implicit identity chains, directory markers, encodings and interactive OAuth configuration fail before writes')
            # The emulator honors JSON API maxResults and page tokens.
            def seed(i):bucket.blob(f'pagination/item-{i:05}').upload_from_string(b'x')
            with ThreadPoolExecutor(max_workers=16) as pool:list(pool.map(seed,range(1005)))
            pages=client.list_blobs('first',prefix='pagination/',page_size=1000).pages;assert len(list(next(pages)))==1000
            values=json.loads(run('lsjson','blob:pagination/','--recursive','--files-only'));assert len(values)==1005 and len({v['Path'] for v in values})==1005
            passed.append('native listing follows JSON continuation beyond 1000 objects without duplicates')
            coord_port=port();base=f'http://127.0.0.1:{coord_port}';db=root/'queue.db'
            def coordinator():
                p=subprocess.Popen([native,'--config',str(service_ini),'serve','--listen',f'127.0.0.1:{coord_port}','--db',str(db)],env=env,stdout=log,stderr=log);processes.append(p)
                deadline=time.monotonic()+20
                while True:
                    try:urllib.request.urlopen(base+'/v1/jobs/missing',timeout=.2)
                    except urllib.error.HTTPError as error:
                        if error.code==401:return p
                    except OSError:pass
                    assert p.poll() is None and time.monotonic()<deadline,'coordinator readiness';time.sleep(.05)
            coord=coordinator();job=json.loads(run('submit',source,'cloud:second/distributed','--coordinator',base,selected=service_ini))['job_id']
            run('submit',source,'cloud:second/distributed/sub','--coordinator',base,selected=service_ini,ok=False)
            stop(coord)
            rsa_key=rsa.generate_private_key(public_exponent=65537,key_size=2048)
            account['private_key']=rsa_key.private_bytes(serialization.Encoding.PEM,serialization.PrivateFormat.PKCS8,serialization.NoEncryption()).decode()
            account_file.write_text(json.dumps(account));coord=coordinator()
            workers=[subprocess.Popen([native,'--config',str(service_ini),'worker','--coordinator',base,'--transfers','2'],env=env,stdout=log,stderr=log) for _ in range(2)];processes.extend(workers)
            status=json.loads(run('status',job,'--wait','--coordinator',base,selected=service_ini));assert status['state']=='succeeded',status
            run('check', '--download',source,'cloud:second/distributed',selected=service_ini)
            passed.append('two workers execute durable GCS tasks after coordinator restart and service-account key rotation; overlapping destination reservations stay protected')
            job=json.loads(run('submit','cloud:second/distributed/','cloud:first/distributed-moved','--mode','move','--coordinator',base,selected=service_ini))['job_id']
            status=json.loads(run('status',job,'--wait','--coordinator',base,selected=service_ini));assert status['state']=='succeeded' and status['done']==2*len(fixtures),status
            assert not list(client.list_blobs('second',prefix='distributed/'));run('check', '--download',source,'cloud:first/distributed-moved',selected=service_ini)
            passed.append('distributed cross-bucket move commits verified receipts before live source removal')
            for worker in workers:stop(worker)
            with sqlite3.connect(db) as connection:
                rows='\n'.join(str(row) for table in ('jobs','tasks') for row in connection.execute('SELECT * FROM '+table));assert '@ini-gcs/' in rows
                for secret in [static,account['private_key'],*auth['tokens']]:assert secret not in rows
                verified=connection.execute('SELECT body,receipt FROM tasks WHERE receipt IS NOT NULL').fetchall();assert len(verified)==2*len(fixtures)
                for body,receipt in verified:
                    data=fixtures[json.loads(body)['object']['key']];assert json.loads(receipt)=={'size':len(data),'sha256':hashlib.sha256(data).hexdigest()}
            passed.append('durable rows retain bucket namespaces and exact SHA-256 receipts without private keys, service account JSON or bearer tokens')
            legacy=root/'legacy.conf';legacy.write_text('[disk]\ntype=local\n');mixed=root/'mixed.toml';mixed.write_text(f'rclone_config={json.dumps(str(legacy))}\n'+config.read_text()+f'\n[bridges.legacy]\npath={json.dumps("disk:"+str(root/"legacy"))}\n')
            run('copy','blob:data/','legacy:',selected=mixed,extra_env={'RUSTCLONE_RCLONE_BIN':reference})
            for key,value in fixtures.items():assert (root/'legacy'/key).read_bytes()==value
            passed.append('optional migration bridge reuses native GCS definitions without command-line credentials')
        finally:
            for process in reversed(processes):stop(process)
            httpd.shutdown();httpd.server_close();client.close();log.close()
    print(json.dumps({'passed':passed,'server':'fake-gcs-server 1.56.1 on loopback','independent_client':'google-cloud-storage 3.9.0 Python SDK','authentication_fixture':'loopback gateway verifies RSA JWT signatures, OAuth claims and explicit tokens; emulator itself does not implement Google IAM','scope':'JSON API existing buckets, explicit service accounts/access tokens/anonymous, resumable uploads and distributed copy/move; no live Google Cloud IAM, user OAuth, ADC/MSI chains, bucket CRUD or persistent GCS upload-session resume'},ensure_ascii=False,indent=2))


if __name__=='__main__':main()
