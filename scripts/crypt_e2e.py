#!/usr/bin/env python3
"""Bidirectional Rclone crypt interoperability and guarded distributed tasks."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request


def port():
    with socket.socket() as s:s.bind(('127.0.0.1',0));return s.getsockname()[1]


def stop(process):
    if process.poll() is None:
        process.terminate()
        try:process.wait(timeout=5)
        except subprocess.TimeoutExpired:process.kill();process.wait()


from comparison_e2e import wait_scanned

def main():
    parser=argparse.ArgumentParser();parser.add_argument('--binary',required=True);parser.add_argument('--rclone',required=True);parser.add_argument('--previous-binary');parser.add_argument('--s3',action='store_true');args=parser.parse_args()
    native=str(Path(args.binary).resolve());reference=str(Path(args.rclone).resolve());previous=str(Path(args.previous_binary).resolve()) if args.previous_binary else None
    if previous:assert subprocess.check_output([previous,'--version'],text=True).strip()=='rustclone 0.13.0'
    passed=[];processes=[];not_run=[]
    with tempfile.TemporaryDirectory(prefix='crypt-e2e-') as temporary:
        root=Path(temporary);log=(root/'services.log').open('w');password='crypt-fixture-密码-A';salt='crypt-fixture-salt-B'
        env={k:v for k,v in os.environ.items() if not k.startswith(('RCLONE_','AWS_'))};env.update(RUSTCLONE_RCLONE_BIN=str(root/'must-not-run-rclone'),RUSTCLONE_CLUSTER_TOKEN='crypt-fixture-cluster-token')
        obscure=lambda value:subprocess.check_output([reference,'obscure',value],env=env).decode().strip()
        hidden=obscure(password);hidden_salt=obscure(salt)
        source=root/'source';source.mkdir()
        fixtures={'zero':b'','one':b'x','65535':b'z'*65535,'65536':b'a'*65536,'65537':b'b'*65537,'large.bin':bytes(range(251))*70000,' dir / 中文 %2F #; ':b'raw name bytes','dir-v2026-11-22-010203-123/file-v2026-11-22-010203-123.txt':b'version shaped file and directory','obfuscation/ÆØ¡!':b'quoted Unicode boundary'}
        for name,data in fixtures.items():path=source/name;path.parent.mkdir(parents=True,exist_ok=True);path.write_bytes(data)
        fixtures={str(p.relative_to(source)):p.read_bytes() for p in source.rglob('*') if p.is_file()}
        selected=root/'default.conf'
        def config(path,base,settings='',extra=''):
            path.write_text(f'[vault]\ntype=crypt\nremote={base}\npassword={hidden}\npassword2={hidden_salt}\n'+settings+'\n'+extra);return path
        def run(*argv,binary=native,config_file=selected,ok=True,extra_env=None):
            result=subprocess.run([binary,'--config',str(config_file),*map(str,argv)],env=env if extra_env is None else dict(env,**extra_env),capture_output=True,timeout=180)
            assert (result.returncode==0)==ok,(argv,result.returncode,result.stderr.decode(errors='replace'),(root/'services.log').read_text()[-1000:])
            return result.stdout
        def upstream(*argv,**kwargs):return run(*argv,binary=reference,**kwargs)
        try:
            cases=[('standard',''),('base64','filename_encoding=base64'),('base32768','filename_encoding=base32768'),('plain-directories','directory_name_encryption=false'),('off','filename_encryption=off'),('custom-suffix','filename_encryption=off\nsuffix=.enc'),('no-suffix','filename_encryption=off\nsuffix=none'),('obfuscate','filename_encryption=obfuscate'),('names-only','no_data_encryption=true')]
            for label,settings in cases:
                file=root/(label+'.conf');base=root/('encrypted-'+label);config(file,base,settings)
                upstream('copy',source,'vault:upstream',config_file=file)
                run('check','--download',source,'vault:upstream',config_file=file)
                run('copy',source,'vault:native',config_file=file);upstream('check',source,'vault:native','--download',config_file=file)
                names=['raw %2F #; ','dir/中文','ÆØ¡!\ud7ff😀','file-v2026-11-22-010203-123.txt','file-v2026-11-22-010260-123.txt']
                encoded_names=run('backend','encode','vault:',*names,config_file=file)
                assert encoded_names==upstream('backend','encode','vault:',*names,config_file=file)
                assert run('backend','decode','vault:',*encoded_names.decode().splitlines(),config_file=file)==upstream('backend','decode','vault:',*encoded_names.decode().splitlines(),config_file=file)
                paths=['native/'+name for name in fixtures];encoded=upstream('backend','encode','vault:',*paths,config_file=file).decode().splitlines();assert len(encoded)==len(fixtures)
                for name,cipher_name in zip(fixtures,encoded):
                    assert (base/cipher_name).is_file(),(label,name,cipher_name)
                    ciphertext=(base/cipher_name).read_bytes();data=fixtures[name]
                    if label=='names-only':assert ciphertext==data
                    else:
                        assert ciphertext.startswith(b'RCLONE\0\0') and len(ciphertext)==32+len(data)+16*((len(data)+65535)//65536)
                        if len(data)>=100:assert data[:100] not in ciphertext
                run('copy','vault:upstream',root/('restored-'+label),config_file=file)
                for name,data in fixtures.items():assert (root/('restored-'+label)/name).read_bytes()==data
                assert {v['Path']:v['Size'] for v in json.loads(run('lsjson','vault:native','--recursive','--files-only',config_file=file))}=={k:len(v) for k,v in fixtures.items()}
                passed.append(f'{label}: actual Rclone writes are read natively; native writes pass upstream download checks and exact encrypted-name/size comparison')
            base=root/'encrypted-standard';config(selected,base)
            for command in ['copyto','moveto']:
                for same_time in [False,True]:
                    results=[]
                    for binary,label in [(native,'rust'),(reference,'go')]:
                        file=root/f'default-{command}-{same_time}-{label}';file.write_bytes(b'evil');os.utime(file,ns=(1700000000000000000,)*2)
                        key=f'vault:default/{file.name}';run('copyto',file,key,binary=binary)
                        file.write_bytes(b'good');os.utime(file,ns=((1700000000000000000 if same_time else 1700000100000000000),)*2)
                        run(command,file,key,binary=binary);results.append((file.exists(),run('cat',key,binary=binary)))
                    assert results[0]==results[1] and results[0][1]==(b'evil' if same_time else b'good'),(command,same_time,results)
                    passed.append(f'crypt default {command} '+('equal mtime skips different plaintext' if same_time else 'different mtime copies when common hashes are absent')+' matches upstream')
            hashless=root/'hashless-check';hashless.mkdir();(hashless/'file').write_bytes(b'good')
            run('copy',hashless,'vault:hashless-check')
            (hashless/'file').write_bytes(b'evil')
            for binary in [native,reference]:
                run('check',hashless,'vault:hashless-check',binary=binary)
                run('check',hashless,'vault:hashless-check','--download',binary=binary,ok=False)
                run('check',hashless,'vault:hashless-check','--download','--size-only',binary=binary)
            passed.append('crypt check uses size when hashes are unavailable; download detects same-size plaintext corruption; size-only priority matches upstream')
            sums=root/'SUMS';sums.write_text(hashlib.md5(b'good').hexdigest()+'  file\n')
            for download in [False,True]:
                for binary in [native,reference]:run('checksum','md5',sums,'vault:hashless-check',*(['--download'] if download else []),binary=binary,ok=download)
                passed.append(f'crypt checksum download={download}: rejects unavailable stored hashes or hashes decrypted bytes, matching upstream')
            run('copyto',sums,'vault:sum-list/SUMS')
            for binary in [native,reference]:run('checksum','md5','vault:sum-list/SUMS','vault:hashless-check','--download',binary=binary)
            passed.append('encrypted SUM input is decoded once and checks encrypted destination bytes against actual upstream')



            for offset,count in [(65530,30),(65536,65536),(-30,17),(0,0),(8*1024*1024,40)]:
                data=fixtures['large.bin'];expected=data[(len(data)+offset if offset<0 else offset):][:count]
                assert run('cat','vault:native/large.bin','--offset',offset,'--count',count)==expected
                assert run('cat','vault:native/large.bin','--offset',offset,'--count',count)==upstream('cat','vault:native/large.bin','--offset',offset,'--count',count)
            passed.append('plaintext byte ranges and zero counts cross authenticated-block and multipart boundaries identically to actual upstream')
            # A fresh nonce makes equivalent content differ physically, while names stay deterministic.
            same_file=upstream('backend','encode','vault:','native/one').decode().strip();first=(base/same_file).read_bytes()
            run('copyto',source/'one','vault:second-one');second_name=upstream('backend','encode','vault:','second-one').decode().strip();assert (base/second_name).read_bytes()!=first
            passed.append('fresh encrypted writes use distinct nonces, while deterministic filename mapping matches actual upstream')
            missing=root/'dry-run.conf';dry_base=root/'must-stay-absent';config(missing,dry_base)
            run('copy',source,'vault:dry','--dry-run',config_file=missing);assert not dry_base.exists()
            passed.append('crypt destination construction and dry-run create neither ciphertext files nor the missing backing directory')
            wrong=root/'wrong.conf';wrong.write_text(selected.read_text().replace(hidden,obscure('wrong-crypt-password'))+'filename_encryption=off\n')
            # Keep filename keys identical to isolate block authentication from name decryption.
            off=root/'off.conf';wrong.write_text(off.read_text().replace(hidden,obscure('wrong-crypt-password')))
            result=run('cat','vault:native/one',config_file=wrong,ok=False)
            encoded_name=upstream('backend','encode','vault:','native/large.bin').decode().strip();cipher_file=base/encoded_name;saved=cipher_file.read_bytes();damaged=bytearray(saved);damaged[32+65552+9]^=1;cipher_file.write_bytes(damaged)
            run('cat','vault:native/large.bin','--offset','65536','--count','8',ok=False)
            target=root/'preserved';target.mkdir();(target/'large.bin').write_bytes(b'old target')
            run('copyto','vault:native/large.bin',target/'large.bin',ok=False);assert (target/'large.bin').read_bytes()==b'old target';cipher_file.write_bytes(saved)
            passed.append('wrong passwords and damaged authenticated blocks fail; failed copies preserve the previously published destination')
            run('copyto',source/'one','vault:bad-source/item');bad_name=upstream('backend','encode','vault:','bad-source/item').decode().strip();bad_file=base/bad_name;original=bad_file.read_bytes();bad_file.write_bytes(b'broken')
            protected=root/'sync-protected';protected.mkdir();(protected/'extra').write_bytes(b'keep')
            run('sync','vault:bad-source/',protected,ok=False);assert (protected/'extra').read_bytes()==b'keep';bad_file.write_bytes(original)
            passed.append('malformed encrypted object sizes abort source planning before sync can delete destination extras')
            junk=base/'not-an-encrypted-filename';junk.write_bytes(b'foreign data')
            run('ls','vault:native');strict=root/'strict.conf';strict.write_text(selected.read_text()+'strict_names=true\n');run('ls','vault:',config_file=strict,ok=False);upstream('ls','vault:',config_file=strict,ok=False);junk.unlink()
            passed.append('default listing ignores foreign undecodable names and strict_names rejects them like actual upstream')
            run('copyto',source/'one','vault:sync/extra');run('sync',source,'vault:sync');run('check','--download',source,'vault:sync')
            run('copyto',source/'one','vault:filtered/extra.bin');run('sync',source,'vault:filtered','--include','*.txt');assert b'extra.bin' in run('ls','vault:filtered')
            run('sync',source,'vault:filtered','--include','*.txt','--delete-excluded');assert b'extra.bin' not in run('ls','vault:filtered')
            run('copyto',source/'one','vault:move-source');run('moveto','vault:move-source','vault:moved/renamed');assert run('cat','vault:moved/renamed')==b'x';assert not (base/upstream('backend','encode','vault:','move-source').decode().strip()).exists()
            passed.append('native crypt sync/filter deletion and renamed moves preserve plaintext behavior and verify published data before source removal')
            # Recursive crypt wrapping uses the same public ObjectStore interface.
            nested=root/'nested.conf';nested.write_text(selected.read_text()+f'\n[nested]\ntype=crypt\nremote=vault:nested-base\npassword={hidden_salt}\npassword2={hidden}\n')
            run('copy',source,'nested:data',config_file=nested);upstream('check',source,'nested:data','--download',config_file=nested)
            passed.append('nested native encryption layers interoperate with actual upstream without a Go runtime dependency')
            toml=root/'native.toml';toml.write_text(f'[crypts.vault]\nremote={json.dumps(str(root/"encrypted-toml"))}\npassword_env="CRYPT_PASSWORD"\nsalt_env="CRYPT_SALT"\n')
            run('copy',source,'vault:data',config_file=toml,extra_env={'CRYPT_PASSWORD':password,'CRYPT_SALT':salt})
            mapped=root/'mapped.conf';config(mapped,root/'encrypted-toml');upstream('check',source,'vault:data','--download',config_file=mapped)
            passed.append('TOML plaintext environment references produce the same crypt format as original obscured-password INI profiles')
            for values in [{'RCLONE_CRYPT_FILENAME_ENCRYPTION':'standard','RCLONE_CONFIG_VAULT_FILENAME_ENCRYPTION':'off'},{'RCLONE_CRYPT_DIRECTORY_NAME_ENCRYPTION':'true','RCLONE_CONFIG_VAULT_DIRECTORY_NAME_ENCRYPTION':'false'}]:
                override=root/'overrides.conf';config(override,root/('override-'+str(len(passed))))
                run('copyto',source/'one','vault:folder/item',config_file=override,extra_env=values)
                assert upstream('cat','vault:folder/item',config_file=override,extra_env=values)==b'x'
                passed.append('backend default-valued environment flags fall through to remote-specific encryption overrides like actual upstream')
            # Configuration and key binding errors must precede writes.
            cycle=root/'cycle.conf';config(cycle,'vault:cycle');run('copyto',source/'one','vault:never',config_file=cycle,ok=False)
            unsupported=root/'unsupported.conf';unsupported.write_text(selected.read_text()+'pass_bad_blocks=true\n');run('copyto',source/'one','vault:never',config_file=unsupported,ok=False)
            passed.append('encryption cycles and unsafe recovery options are rejected before destination publication')
            coord_port=port();url=f'http://127.0.0.1:{coord_port}';db=root/'queue.db'
            def coordinator(binary=native,config_file=selected,database=db):
                process=subprocess.Popen([binary,'--config',str(config_file),'serve','--listen',f'127.0.0.1:{coord_port}','--db',str(database),'--max-attempts','1'],env=env,stdout=log,stderr=log);processes.append(process)
                deadline=time.monotonic()+20
                while True:
                    try:urllib.request.urlopen(url+'/v1/jobs/missing',timeout=.2)
                    except urllib.error.HTTPError as error:
                        if error.code==401:return process
                    except OSError:pass
                    assert process.poll() is None and time.monotonic()<deadline,'coordinator readiness';time.sleep(.05)
            def worker(binary=native,config_file=selected,idle=False):
                argv=[binary,'--config',str(config_file),'worker','--coordinator',url,'--transfers','2']
                if idle:argv+=['--idle-exit-seconds','1']
                process=subprocess.Popen(argv,env=env,stdout=log,stderr=log);processes.append(process);return process
            def request(path,data=None,headers=None):
                request=urllib.request.Request(url+path,data=json.dumps(data).encode() if data is not None else None,headers={'Authorization':'Bearer '+env['RUSTCLONE_CLUSTER_TOKEN'],'Content-Type':'application/json',**(headers or {})})
                return json.load(urllib.request.urlopen(request,timeout=10))
            if previous:
                old_db=root/'old.db';old=coordinator(binary=previous,database=old_db)
                run('submit',source,'vault:old-coordinator-must-not-write','--coordinator',url,ok=False)
                with sqlite3.connect(old_db) as connection:assert connection.execute('SELECT COUNT(*) FROM jobs').fetchone()[0]==0
                stop(old);passed.append('current client rejects actual v0.13 coordinator without queuing any encrypted job when protocol 6 is absent')
            else:not_run.append('actual v0.13 coordinator and Worker compatibility')
            coord=coordinator();job=json.loads(run('submit',source,'vault:distributed','--coordinator',url))['job_id']
            run('submit',source,base,'--coordinator',url,ok=False)
            lease=request('/v1/claim',{}, {'X-Rustclone-Protocol':'4'});assert lease['lease'] is None
            if previous:
                old_worker=worker(binary=previous,idle=True);assert old_worker.wait(timeout=10)==0
            wait_scanned(request,job)
            status=request('/v1/jobs/'+job);assert status['pending']==len(fixtures) and status['running']==status['done']==status['failed']==0,status
            with sqlite3.connect(db) as connection:assert connection.execute('SELECT SUM(attempts) FROM tasks WHERE job_id=?',(job,)).fetchone()[0]==0
            passed.append('ordinary protocol-4 claimers receive no encrypted tasks; raw backing paths share physical reservations')
            if previous:passed.append('actual v0.13 Worker exits idle without leasing any encrypted task or incrementing attempts')
            stop(coord);coord=coordinator();workers=[worker(),worker()]
            status=json.loads(run('status',job,'--wait','--coordinator',url));assert status['state']=='succeeded',status;run('check','--download',source,'vault:distributed')
            job=json.loads(run('submit','vault:distributed/',root/'distributed-moved','--mode','move','--coordinator',url))['job_id']
            status=json.loads(run('status',job,'--wait','--coordinator',url));assert status['state']=='succeeded' and status['done']==2*len(fixtures),status
            for name,data in fixtures.items():assert (root/'distributed-moved'/name).read_bytes()==data
            assert json.loads(run('size','vault:distributed','--json'))['count']==0
            passed.append('two Workers complete encrypted copy after coordinator restart and receipt-backed decrypted move before encrypted source removal')
            for process in workers:stop(process)
            # Wrong encryption keys are configuration changes, not transport credential rotation.
            job=json.loads(run('submit',source,'vault:key-bound','--coordinator',url))['job_id'];bad=root/'bad-worker.conf';bad.write_text(selected.read_text().replace(hidden,obscure('different-encryption-key')))
            bad_worker=worker(config_file=bad)
            deadline=time.monotonic()+20
            while request('/v1/jobs/'+job)['state']!='failed':assert bad_worker.poll() is None and time.monotonic()<deadline;time.sleep(.05)
            stop(bad_worker);assert json.loads(run('size','vault:key-bound','--json'))['count']==0
            stop(coord);coord=coordinator(config_file=bad)
            run('submit','vault:data/',root/'wrong-coordinator-must-not-report-empty-success','--coordinator',url,ok=False)
            run('submit',source,'vault:must-not-bypass-old-reservation','--coordinator',url,config_file=bad,ok=False)
            stop(coord);coord=coordinator();run('retry',job,'--coordinator',url);workers=[worker(),worker()]
            status=json.loads(run('status',job,'--wait','--coordinator',url));assert status['state']=='succeeded',status;run('check','--download',source,'vault:key-bound')
            passed.append('client/coordinator encryption-key mismatches reject submission; wrong-key Workers publish nothing; persisted key bindings preserve old reservations until correct keys are restored for retry')
            for process in workers:stop(process)
            with sqlite3.connect(db) as connection:
                rows='\n'.join(str(row) for table in ('jobs','tasks') for row in connection.execute('SELECT * FROM '+table));assert '@crypt/' in rows
                for secret in (password,salt,hidden,hidden_salt):assert secret not in rows
                receipts=connection.execute('SELECT body,receipt FROM tasks WHERE receipt IS NOT NULL').fetchall();assert len(receipts)==2*len(fixtures)
                for body,receipt in receipts:
                    data=fixtures[json.loads(body)['object']['key']];assert json.loads(receipt)=={'size':len(data),'sha256':hashlib.sha256(data).hexdigest()}
            passed.append('durable tasks contain bound physical namespaces and plaintext SHA-256 receipts without passwords, obscured passwords or encryption keys')
            stop(coord)
            legacy=root/'legacy.conf';legacy.write_text('[disk]\ntype=local\n');mixed=root/'mixed.toml';mixed.write_text('rclone_config='+json.dumps(str(legacy))+'\n'+toml.read_text()+f'\n[bridges.legacy]\npath={json.dumps("disk:"+str(root/"legacy"))}\n')
            run('copy','vault:data','legacy:',config_file=mixed,extra_env={'CRYPT_PASSWORD':password,'CRYPT_SALT':salt,'RUSTCLONE_RCLONE_BIN':reference})
            for name,data in fixtures.items():assert (root/'legacy'/name).read_bytes()==data
            passed.append('explicit migration bridge reconstructs native crypt and underlying connection definitions using environment credentials')
            if args.s3:
                import boto3
                from botocore.config import Config as BotoConfig
                moto_port=port();endpoint=f'http://127.0.0.1:{moto_port}'
                moto=subprocess.Popen([sys.executable,'-m','moto.server','-H','127.0.0.1','-p',str(moto_port)],env=env,stdout=log,stderr=log);processes.append(moto)
                s3=boto3.client('s3',endpoint_url=endpoint,aws_access_key_id='fixture',aws_secret_access_key='fixture-secret',region_name='us-east-1',config=BotoConfig(s3={'addressing_style':'path'}));deadline=time.monotonic()+30
                while True:
                    try:s3.create_bucket(Bucket='encrypted-fixture');break
                    except Exception:assert moto.poll() is None and time.monotonic()<deadline;time.sleep(.05)
                cloud=root/'s3.conf';config(cloud,'cloud:encrypted-fixture/objects',extra=f'[cloud]\ntype=s3\nprovider=Other\nendpoint={endpoint}\naccess_key_id=fixture\nsecret_access_key=fixture-secret\nencoding=None\n')
                run('copy',source,'vault:data',config_file=cloud);upstream('check',source,'vault:data','--download',config_file=cloud)
                encoded=upstream('backend','encode','vault:','data/large.bin',config_file=cloud).decode().strip();raw=s3.get_object(Bucket='encrypted-fixture',Key='objects/'+encoded)['Body'].read();assert raw.startswith(b'RCLONE\0\0') and fixtures['large.bin'][:100] not in raw
                coord=coordinator(config_file=cloud);job=json.loads(run('submit',source,'vault:distributed','--coordinator',url,config_file=cloud))['job_id'];workers=[worker(config_file=cloud),worker(config_file=cloud)]
                status=json.loads(run('status',job,'--wait','--coordinator',url,config_file=cloud));assert status['state']=='succeeded',status
                upstream('check',source,'vault:distributed','--download',config_file=cloud)
                passed.append('native crypt wraps independent S3 multipart storage and two Workers; Boto3 sees ciphertext only and actual upstream verifies plaintext')
                job=json.loads(run('submit','vault:data/','cloud:encrypted-fixture/decrypted','--coordinator',url,config_file=cloud))['job_id']
                status=json.loads(run('status',job,'--wait','--coordinator',url,config_file=cloud));assert status['state']=='succeeded',status
                for name,data in fixtures.items():assert s3.get_object(Bucket='encrypted-fixture',Key='decrypted/'+name)['Body'].read()==data
                passed.append('encrypted S3 sources feed native plaintext S3 destinations, including the large-file journal path, with independently verified bytes')
            else:not_run.append('independent S3 crypt wrapper')
        finally:
            for process in reversed(processes):stop(process)
            log.close()
    print(json.dumps({'passed':passed,'reference':'rclone v1.76.0','previous_binary_sha256':hashlib.sha256(Path(previous).read_bytes()).hexdigest() if previous else None,'not_run':not_run,'scope':'native crypt interoperable data/name format, guarded distributed tasks and independent loopback processes; no physical multi-host deployment, crypt server-side cross-config optimization, full metadata/empty-directory parity or persistent encrypted-destination upload resume'},ensure_ascii=False,indent=2))


if __name__=='__main__':main()
