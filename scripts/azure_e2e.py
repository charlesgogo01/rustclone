#!/usr/bin/env python3
"""Native Azure Blob against Microsoft's independent Azurite implementation."""
import argparse
import base64
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime,timedelta,timezone
import gzip
import hashlib
import json
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request

ACCOUNT='devstoreaccount1'
# Microsoft's public emulator key, used only on loopback.
KEY='Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=='


def port():
    with socket.socket() as s:s.bind(('127.0.0.1',0));return s.getsockname()[1]


def stop(p):
    if p.poll() is None:
        p.terminate()
        try:p.wait(timeout=5)
        except subprocess.TimeoutExpired:p.kill();p.wait()


def main():
    parser=argparse.ArgumentParser();parser.add_argument('--binary',default='target/debug/rustclone');parser.add_argument('--azurite',required=True);parser.add_argument('--rclone',required=True);parser.add_argument('--contract-only',action='store_true');parser.add_argument('--versioning',action='store_true');args=parser.parse_args()
    from azure.storage.blob import BlobServiceClient,ContainerSasPermissions,ContentSettings,generate_container_sas,generate_account_sas,ResourceTypes,AccountSasPermissions
    native=str(Path(args.binary).resolve());reference=str(Path(args.rclone).resolve());azurite=str(Path(args.azurite).resolve());passed=[];processes=[]
    with tempfile.TemporaryDirectory(prefix='native-azure-') as temporary:
        root=Path(temporary);blob_port=port();endpoint=f'http://127.0.0.1:{blob_port}/{ACCOUNT}';second=base64.b64encode(bytes(range(64))).decode()
        env={k:v for k,v in os.environ.items() if not k.startswith(('RCLONE_','AZURE_'))}
        env.update(AZURITE_ACCOUNTS=f'{ACCOUNT}:{KEY}:{second}',AZURE_FIXTURE_KEY=KEY,RUSTCLONE_RCLONE_BIN=str(root/'must-not-run-rclone'),RUSTCLONE_CLUSTER_TOKEN='azure-loopback-fixture-token')
        log=(root/'services.log').open('w')
        service=BlobServiceClient(endpoint,credential=KEY,api_version='2023-11-03')
        server_args=[azurite,'--blobHost','127.0.0.1','--blobPort',str(blob_port),'--location',str(root/'data'),'--silent','--disableTelemetry','--disableProductStyleUrl','--skipApiVersionCheck']
        if args.versioning:server_args+=['--accountConfigAsJson',json.dumps({'isBlobVersioningEnabled':True})]
        server=subprocess.Popen(server_args,env=env,stdout=log,stderr=log);processes.append(server)
        try:
            deadline=time.monotonic()+30
            while True:
                try:list(service.list_containers());break
                except Exception:
                    assert server.poll() is None,(root/'services.log').read_text()
                    assert time.monotonic()<deadline,'Azurite readiness';time.sleep(.05)
            for container in ('first','second','public'):service.create_container(container,public_access='container' if container=='public' else None)
            config=root/'native.toml';config.write_text(f'''[services.blob]
kind="azure-blob"
account="{ACCOUNT}"
container="first"
endpoint={json.dumps(endpoint)}
access_key_env="AZURE_FIXTURE_KEY"
allow_http=true
[services.other]
kind="azure-blob"
account="{ACCOUNT}"
container="second"
endpoint={json.dumps(endpoint)}
access_key_env="AZURE_FIXTURE_KEY"
allow_http=true
''')
            def run(*argv,selected=config,extra_env=None,ok=True):
                result=subprocess.run([native,'--config',str(selected),*map(str,argv)],env=env if extra_env is None else dict(env,**extra_env),capture_output=True,timeout=180)
                assert (result.returncode==0)==ok,(argv,result.returncode,result.stderr.decode(errors='replace'),(root/'services.log').read_text()[-1800:])
                return result.stdout
            if args.contract_only:
                result=subprocess.run(['cargo','test','--locked','--test','azure','--','--ignored','--nocapture'],env=dict(env,AZURE_TEST_CONFIG=str(config),AZURE_TEST_VERSIONING=str(int(args.versioning))),capture_output=True,text=True,timeout=180)
                assert result.returncode==0,(result.stdout,result.stderr)
                print(json.dumps({'passed':['Azure ObjectStore contract']},indent=2));return
            source=root/'source';(source/' folder ').mkdir(parents=True)
            fixtures={'zero':b'',' raw [1] %2F & #;.txt ':b'literal raw filename',' folder /中文 文件':b'hello\0world','large.bin':bytes(range(251))*45000}
            for key,value in fixtures.items():(source/key).write_bytes(value)
            run('copy',source,'blob:dry-run','--dry-run');assert not list(service.get_container_client('first').list_blobs(name_starts_with='dry-run/'))
            run('copy',source,'blob:data','--transfers','3');run('check', '--download',source,'blob:data')
            first=service.get_container_client('first')
            for key,value in fixtures.items():assert first.download_blob('data/'+key).readall()==value
            passed.append('native SharedKey copy preserves raw UTF-8, leading/trailing whitespace, literal percent sequences, zero bytes and multipart content')
            run('copy','blob:data/',root/'roundtrip');run('check', '--download',source,root/'roundtrip')
            run('copy','blob:data/','other:copied');run('check', '--download',source,'other:copied')
            assert run('cat','blob:data/large.bin','--offset','-6','--count','3')==fixtures['large.bin'][-6:-3]
            run('copyto','blob:data/large.bin','other:renamed/deep/file.bin')
            assert json.loads(run('size','blob:data/','--json'))['bytes']==sum(map(len,fixtures.values()))
            assert {v['Path'] for v in json.loads(run('lsjson','blob:data/','--recursive','--files-only'))}==set(fixtures)
            passed.append('native cross-container copy, renamed objects, byte ranges, JSON listing and size')
            original=gzip.compress(b'raw stored compressed object'*100)
            first.upload_blob('compressed/object',original,content_settings=ContentSettings(content_encoding='gzip'))
            assert run('cat','blob:compressed/object')==original
            run('copyto','blob:compressed/object',root/'compressed-copy');assert (root/'compressed-copy').read_bytes()==original
            passed.append('stored Content-Encoding gzip blobs retain their raw compressed bytes during reads and copy')
            first.upload_blob('data/extra',b'keep until scan succeeds')
            # Flat object storage has no missing-prefix distinction: mirror the
            # source-container failure barrier instead of inventing one.
            missing=root/'missing.toml';missing.write_text(config.read_text().replace('container="first"','container="absent"'))
            run('sync','blob:','other:copied',selected=missing,ok=False)
            assert service.get_container_client('second').get_blob_client('copied/large.bin').exists()
            run('sync',source,'blob:data');assert not first.get_blob_client('data/extra').exists()
            first.upload_blob('filtered/keep.txt',b'old');first.upload_blob('filtered/leave.bin',b'protected')
            filter_source=root/'filter-source';filter_source.mkdir();(filter_source/'keep.txt').write_bytes(b'new')
            run('sync',filter_source,'blob:filtered','--include','*.txt');assert first.get_blob_client('filtered/leave.bin').exists()
            run('sync',filter_source,'blob:filtered','--include','*.txt','--delete-excluded');assert not first.get_blob_client('filtered/leave.bin').exists()
            passed.append('sync deletion waits for valid source-container scan; filtering protects excluded targets unless explicitly selected for deletion')
            run('copyto',source/' raw [1] %2F & #;.txt ','blob:move-source/raw %2F ')
            run('moveto','blob:move-source/raw %2F ','other:move-target/new name ')
            assert not first.get_blob_client('move-source/raw %2F ').exists()
            assert service.get_container_client('second').download_blob('move-target/new name ').readall()==fixtures[' raw [1] %2F & #;.txt ']
            passed.append('native cross-container moveto verifies destination SHA-256 before deleting the source')
            run('copyto',source/'zero','blob:bad-auth',extra_env={'AZURE_FIXTURE_KEY':second[:-4]+'AAAA'},ok=False);assert not first.get_blob_client('bad-auth').exists()
            passed.append('invalid SharedKey authentication is rejected before publication')
            contract_env=dict(env,AZURE_TEST_CONFIG=str(config),AZURE_TEST_VERSIONING=str(int(args.versioning)))
            result=subprocess.run(['cargo','test','--locked','--test','azure','--','--ignored'],env=contract_env,capture_output=True,text=True,timeout=180)
            assert result.returncode==0,(result.stdout,result.stderr)
            passed.append('independent ObjectStore contract covers block publication, abort, create-only writes, ETag conditions, ranges and idempotent delete')
            if args.versioning:passed.append('versioned-account contract reads a prior blob version after overwrite while ordinary reads return the current version')
            # One Rclone profile spans different containers; the key never enters
            # the durable namespace, serialized config or task rows.
            ini=root/'rclone.conf';ini.write_text(f'[cloud]\ntype=azureblob\naccount={ACCOUNT}\nkey={KEY}\nendpoint={endpoint}\nno_check_container=true\nhns=false\nencoding=None\n[shortcut]\ntype=alias\nremote=cloud:first/data\n')
            expected=subprocess.check_output([reference,'--config',str(ini),'ls','cloud:first/data/'],env=env)
            assert sorted(run('ls','cloud:first/data/',selected=ini).splitlines())==sorted(expected.splitlines())
            run('copy','shortcut:','cloud:second/ini',selected=ini);run('check', '--download','cloud:first/data/','cloud:second/ini/',selected=ini)
            run('copy','shortcut:','cloud:first/data/sub','--dry-run',selected=ini,ok=False)
            passed.append('native Rclone INI shared key, multiple containers, aliases and listing agree with actual pinned upstream')
            for flags in [('--min-age','1y'),('--max-age','1y'),('--hash-filter','1/3'),('--hash-filter','2/3','--max-age','1y')]:
                expected=subprocess.check_output([reference,'--config',str(ini),'ls','cloud:first/data/',*flags],env=env)
                assert sorted(run('ls','cloud:first/data/',*flags,selected=ini).splitlines())==sorted(expected.splitlines())
            passed.append('native remote Blob age and hash selections match pinned upstream for service modification times and exact raw names')
            env_ini=root/'env.conf';env_ini.write_text(ini.read_text().replace(f'key={KEY}','key=bad-file-value'))
            run('ls','cloud:first/data/',selected=env_ini,extra_env={'RCLONE_CONFIG_CLOUD_KEY':KEY})
            passed.append('remote-specific environment credential override authenticates natively without writing the key into tasks')
            connection=root/'connection.conf';connection.write_text(f'[cloud]\ntype=azureblob\nconnection_string=DefaultEndpointsProtocol=http;AccountName={ACCOUNT};AccountKey={KEY};BlobEndpoint={endpoint};\nhns=false\nencoding=None\n')
            for binary in (native,reference):
                result=subprocess.run([binary,'--config',str(connection),'ls','cloud:first/data/'],env=env,capture_output=True);assert result.returncode==0,result.stderr
            emulator=root/'emulator.conf';emulator.write_text(f'[cloud]\ntype=azureblob\nuse_emulator=true\nendpoint={endpoint}\nhns=false\nencoding=None\n')
            run('ls','cloud:first/data/',selected=emulator)
            passed.append('native INI connection-string and explicit emulator authentication access the same existing containers')
            expiry=datetime.now(timezone.utc)+timedelta(hours=1)
            sas=generate_container_sas(ACCOUNT,'first',account_key=KEY,permission=ContainerSasPermissions(read=True,write=True,delete=True,list=True,create=True),expiry=expiry)
            sas_config=root/'sas.conf';sas_config.write_text(f'[cloud]\ntype=azureblob\nsas_url={endpoint}/first?{sas}\nhns=false\nno_check_container=true\nencoding=None\n')
            run('ls','cloud:first/data/',selected=sas_config)
            run('copyto',source/'zero','cloud:first/sas-written',selected=sas_config);assert first.get_blob_client('sas-written').exists()
            run('moveto','cloud:first/sas-written','cloud:first/sas-moved',selected=sas_config)
            assert not first.get_blob_client('sas-written').exists() and first.get_blob_client('sas-moved').exists()
            run('copyto',source/'zero','cloud:second/must-not-write',selected=sas_config,ok=False)
            expected=subprocess.check_output([reference,'--config',str(sas_config),'ls','cloud:first/data/'],env=env)
            assert sorted(run('ls','cloud:first/data/',selected=sas_config).splitlines())==sorted(expected.splitlines())
            passed.append('container SAS URL authenticates native reads/writes and cannot be remapped to another container; listing matches upstream')
            readonly=generate_container_sas(ACCOUNT,'first',account_key=KEY,permission=ContainerSasPermissions(read=True,list=True),expiry=expiry)
            readonly_config=root/'readonly.conf';readonly_config.write_text(sas_config.read_text().replace(sas,readonly))
            run('ls','cloud:first/data/',selected=readonly_config)
            run('copyto',source/'zero','cloud:first/read-only-must-fail',selected=readonly_config,ok=False);assert not first.get_blob_client('read-only-must-fail').exists()
            # Rejected SAS requests must not persist the query credential in errors.
            result=subprocess.run([native,'--config',str(readonly_config),'copyto',str(source/'zero'),'cloud:first/read-only-must-fail'],env=env,capture_output=True)
            signature=urllib.parse.parse_qs(urllib.parse.urlsplit('?'+readonly).query)['sig'][0]
            assert signature.encode() not in result.stderr and readonly.encode() not in result.stderr
            passed.append('read-only SAS rejects writes, and authentication diagnostics omit SAS query credentials')
            account_sas=generate_account_sas(ACCOUNT,account_key=KEY,resource_types=ResourceTypes(service=True,container=True,object=True),permission=AccountSasPermissions(read=True,write=True,delete=True,list=True,create=True),expiry=expiry)
            account_config=root/'account-sas.conf';account_config.write_text(f'[cloud]\ntype=azureblob\nsas_url={endpoint}?{account_sas}\nhns=false\nno_check_container=true\nencoding=None\n')
            run('copy','cloud:first/data/','cloud:second/account-sas',selected=account_config)
            run('check', '--download',source,'cloud:second/account-sas',selected=account_config)
            sas_connection=root/'sas-connection.conf';sas_connection.write_text(f'[cloud]\ntype=azureblob\nconnection_string=AccountName={ACCOUNT};SharedAccessSignature={account_sas};BlobEndpoint={endpoint};\nhns=false\nno_check_container=true\nencoding=None\n')
            for binary in (native,reference):
                result=subprocess.run([binary,'--config',str(sas_connection),'ls','cloud:first/data/'],env=env,capture_output=True);assert result.returncode==0,result.stderr
            passed.append('account SAS and SAS connection strings access multiple containers; supported INI listing also succeeds with upstream')
            service.get_container_client('public').upload_blob('public-item',b'public fixture')
            anonymous=root/'anonymous.conf';anonymous.write_text(f'[cloud]\ntype=azureblob\naccount={ACCOUNT}\nendpoint={endpoint}\nhns=false\nencoding=None\n')
            assert run('cat','cloud:public/public-item',selected=anonymous)==b'public fixture'
            run('cat','cloud:first/data/zero',selected=anonymous,ok=False)
            passed.append('explicit anonymous mode can read a public container and cannot read a private container')
            for option in ('env_auth=true','hns=true','directory_markers=true','access_tier=Archive'):
                unsupported=root/'unsupported.conf';unsupported.write_text(ini.read_text().split('[shortcut]')[0]+option+'\n')
                run('copyto',source/'zero','cloud:first/unsupported-must-fail',selected=unsupported,ok=False)
                assert not first.get_blob_client('unsupported-must-fail').exists()
            passed.append('unsupported identity chains, hierarchical namespaces, directory markers and storage tiers fail before writes')
            # More than Azure's normal 5000-object service page validates continuation.
            def seed(i):first.upload_blob(f'pagination/item-{i:05}',b'x')
            with ThreadPoolExecutor(max_workers=16) as pool:list(pool.map(seed,range(5005)))
            pages=first.list_blobs(name_starts_with='pagination/',results_per_page=5000).by_page();assert len(list(next(pages)))==5000
            values=json.loads(run('lsjson','blob:pagination/','--recursive','--files-only'));assert len(values)==5005 and len({v['Path'] for v in values})==5005
            passed.append('native Azure listing follows continuation beyond 5000 objects without duplicates')
            coord_port=port();base=f'http://127.0.0.1:{coord_port}';db=root/'queue.db'
            def coordinator(selected=ini):
                p=subprocess.Popen([native,'--config',str(selected),'serve','--listen',f'127.0.0.1:{coord_port}','--db',str(db)],env=env,stdout=log,stderr=log);processes.append(p)
                deadline=time.monotonic()+20
                while True:
                    try:urllib.request.urlopen(base+'/v1/jobs/missing',timeout=.2)
                    except urllib.error.HTTPError as e:
                        if e.code==401:return p
                    except OSError:pass
                    assert p.poll() is None and time.monotonic()<deadline,'coordinator readiness';time.sleep(.05)
            coord=coordinator();job=json.loads(run('--atomic-scan','submit',source,'cloud:second/distributed','--coordinator',base))['job_id']
            run('submit',source,'cloud:second/distributed/sub','--coordinator',base,ok=False)
            stop(coord);ini.write_text(ini.read_text().replace(KEY,second));coord=coordinator()
            workers=[subprocess.Popen([native,'--config',str(ini),'worker','--coordinator',base,'--transfers','2'],env=env,stdout=log,stderr=log) for _ in range(2)];processes.extend(workers)
            status=json.loads(run('status',job,'--wait','--coordinator',base));assert status['state']=='succeeded',status
            run('check', '--download',source,'cloud:second/distributed',selected=ini)
            passed.append('two workers resume durable Azure tasks after coordinator restart and valid SharedKey rotation; target reservations remain intact')
            job=json.loads(run('submit','cloud:second/distributed/','cloud:first/distributed-moved','--mode','move','--coordinator',base))['job_id']
            status=json.loads(run('status',job,'--wait','--coordinator',base));assert status['state']=='succeeded' and status['done']==2*len(fixtures)
            assert not list(service.get_container_client('second').list_blobs(name_starts_with='distributed/'))
            run('check', '--download',source,'cloud:first/distributed-moved',selected=ini)
            passed.append('distributed cross-container move commits verified-copy receipts before source removal')
            for p in workers:stop(p)
            stop(coord);coord=coordinator(sas_config)
            job=json.loads(run('submit',source,'cloud:first/sas-distributed','--coordinator',base,selected=sas_config))['job_id']
            workers=[subprocess.Popen([native,'--config',str(sas_config),'worker','--coordinator',base,'--transfers','2'],env=env,stdout=log,stderr=log) for _ in range(2)];processes.extend(workers)
            status=json.loads(run('status',job,'--wait','--coordinator',base));assert status['state']=='succeeded',status
            run('check', '--download',source,'cloud:first/sas-distributed',selected=sas_config)
            for p in workers:stop(p)
            passed.append('two workers execute container-SAS tasks while durable rows retain no SAS URL or signature')
            with sqlite3.connect(db) as connection:
                rows='\n'.join(str(row) for table in ('jobs','tasks') for row in connection.execute('SELECT * FROM '+table))
                assert '@ini-azure/' in rows
                for secret in (KEY,second,sas,readonly,signature,account_sas):assert secret not in rows
                verified=connection.execute('SELECT body,receipt FROM tasks WHERE receipt IS NOT NULL').fetchall()
                assert len(verified)==2*len(fixtures)
                for body,receipt in verified:
                    data=fixtures[json.loads(body)['object']['key']];receipt=json.loads(receipt)
                    assert receipt=={'size':len(data),'sha256':hashlib.sha256(data).hexdigest()}
            passed.append('durable job/task rows contain container namespaces and receipts without shared keys or SAS credentials')
            legacy=root/'legacy.conf';legacy.write_text('[disk]\ntype=local\n')
            mixed=root/'mixed.toml';mixed.write_text(f'rclone_config={json.dumps(str(legacy))}\n'+config.read_text()+f'\n[bridges.legacy]\npath={json.dumps("disk:"+str(root/"legacy"))}\n')
            run('copy','blob:data/','legacy:',selected=mixed,extra_env={'RUSTCLONE_RCLONE_BIN':reference})
            for key,value in fixtures.items():assert (root/'legacy'/key).read_bytes()==value
            passed.append('optional migration bridge shares native Azure SharedKey connection definitions without command-line credentials')
        finally:
            for p in reversed(processes):stop(p)
            service.close();log.close()
    print(json.dumps({'passed':passed,'server':'Azurite 3.38.0 Blob service on loopback; API-version compatibility check explicitly disabled','independent_client':'azure-storage-blob 12.31.1 Python SDK','versioning_enabled':args.versioning,'native_binary_dependency':'upstream Rclone unavailable during native scenarios','scope':'flat Blob SharedKey, container SAS, connection strings, anonymous reads and distributed copy/move; no live Azure account or OAuth/MSI identity-chain validation'},ensure_ascii=False,indent=2))


if __name__=='__main__':main()
