#!/usr/bin/env python3
"""All pinned algorithms, hash CLI streams and capability-gated distributed SUMs."""
import argparse,hashlib,json,os,shutil,sqlite3,subprocess,tempfile,time,urllib.error,urllib.request
from pathlib import Path
from comparison_e2e import port,stop
HASHES=['md5','sha1','whirlpool','crc32','sha256','sha512','blake3','xxh3','xxh128','crc32c','dropbox','hidrive','mailru','quickxor']
ALIASES=['MD5','SHA-1','Whirlpool','CRC-32','SHA-256','SHA-512','BLAKE3','XXH3','XXH128','CRC-32C','DropboxHash','HiDriveHash','MailruHash','QuickXorHash']


def main():
    ap=argparse.ArgumentParser();ap.add_argument('--binary',required=True);ap.add_argument('--rclone',required=True);ap.add_argument('--previous-binary');args=ap.parse_args()
    native=str(Path(args.binary).resolve());reference=str(Path(args.rclone).resolve());previous=str(Path(args.previous_binary).resolve()) if args.previous_binary else None
    if previous:assert subprocess.check_output([previous,'--version'],text=True).strip()=='rustclone 0.23.0'
    env={k:v for k,v in os.environ.items() if not k.startswith(('RCLONE_','AWS_'))};env.update(RUSTCLONE_RCLONE_BIN='/must-not-run-rclone',RUSTCLONE_CLUSTER_TOKEN='extended-hash-fixture-token')
    passed=[];not_run=[];processes=[]
    with tempfile.TemporaryDirectory(prefix='rustclone-hashsum-') as tmp,open(Path(tmp)/'services.log','w') as log:
        root=Path(tmp);empty=root/'empty.conf';empty.write_text('')
        def run(*argv,binary=native,config=empty,data=None,ok=True):
            r=subprocess.run([binary,'--config',str(config),*map(str,argv)],input=data,env=env,capture_output=True,timeout=240)
            assert (r.returncode==0)==ok,(argv,binary,r.returncode,r.stderr.decode(errors='replace'),(root/'services.log').read_text()[-1200:]);return r.stdout
        def same(*argv,**kw):
            a=run(*argv,**kw);b=run(*argv,binary=reference,**kw);assert sorted(a.splitlines())==sorted(b.splitlines()),(argv,a[:400],b[:400]);return a
        try:
            same('hashsum');passed.append('hashsum advertises exactly the pinned upstream 14 algorithms')
            files=root/'source';files.mkdir();pattern=bytes(range(251))
            lengths=[0,1,19,20,21,63,64,65,159,160,161,2199,2200,2201,4095,4096,4097,1048575,1048576,1048577,4194303,4194304,4194305]
            for size in lengths:(files/f'{size:08}.bin').write_bytes((pattern*(size//251+1))[:size])
            (files/' raw %2F & #; 中文 ').write_bytes(b'raw\x00data')
            for hash,alias in zip(HASHES,ALIASES):
                for flags in [[],['--download'],['--base64'],['--download','--base64']]:
                    same('hashsum',alias,files,*flags);passed.append('all block/length-boundary files '+hash+' '+' '.join(flags))
                for data in [b'',bytes(range(251))*301]:
                    for flags in [[],['--base64']]:
                        same('hashsum',hash,'-',*flags,data=data);same('hashsum',hash,*flags,data=data)
                        passed.append(f'{hash} stdin omitted/hyphen length={len(data)} '+' '.join(flags))
            # A sparse nonzero 256 MiB boundary forces the third HiDrive hierarchy level.
            for size in [4096*256*256-1,4096*256*256,4096*256*256+1]:
                path=root/'hierarchy';
                with path.open('wb') as f:f.write(b'a');f.seek(size-1);f.write(b'z')
                same('hashsum','hidrive',path);passed.append(f'HiDrive sparse hierarchy boundary {size} matches upstream')
            for command in ['md5sum','sha1sum']:
                for flags in [[],['--download'],['--base64'],['--base64=true','--base64=false'],['--download=1','--download=0']]:
                    same(command,files,*flags);passed.append(command+' option parity '+' '.join(flags))
            for label,selected in [('all',[]),('selected',['--hash-type','DropboxHash','--hash-type','quickxor','--hash-type','sha512'])]:
                outputs=[]
                for binary in [native,reference]:
                    data=json.loads(run('lsjson',files,'--hash',*selected,binary=binary));outputs.append({x['Path']:x.get('Hashes') for x in data})
                assert outputs[0]==outputs[1],label;passed.append('local lsjson '+label+' backend hashes match upstream for all boundary files')
            if os.geteuid()!=0:
                partial=root/'partial';partial.mkdir();denied=partial/'denied';denied.write_bytes(b'secret');(partial/'readable').write_bytes(b'good');denied.chmod(0)
                try:
                    same('hashsum','md5',partial,ok=False)
                    for binary in [native,reference]:
                        items={x['Path']:x for x in json.loads(run('lsjson',partial,'--hash',binary=binary))};assert 'Hashes' not in items['denied'] and len(items['readable']['Hashes'])==14
                    passed.append('unreadable local hashes fail independently: hashsum continues other files, JSON logs errors and omits only unavailable hashes')
                finally:denied.chmod(0o600)
            else:not_run.append('unreadable local hash test requires a non-root user')
            for hash in HASHES:
                reports=[]
                for binary,label in [(native,'rust'),(reference,'go')]:
                    target=root/('output-'+hash+'-'+label);target.write_bytes(b'obsolete');out=run('hashsum',hash,files,'--base64','--output-file',target,binary=binary);assert out==b'';reports.append(sorted(target.read_bytes().splitlines()))
                assert reports[0]==reports[1];passed.append(hash+' output-file overwrites previous bytes and keeps stdout empty')
            for flag in ['--checkers=0','--transfers=0','--checkers=257','--transfers=257']:
                run('hashsum','md5',files,flag,ok=False)
            passed.append('hash execution concurrency bounds reject invalid native limits')
            # Hash aliases delegate to the existing SUM planner, not a second parser.
            tiny=root/'tiny';tiny.mkdir();(tiny/'file').write_bytes(b'good');(tiny/'space file').write_bytes(b'other')
            sums={}
            for hash in HASHES:
                sumfile=root/(hash+'.SUMS');sumfile.write_bytes(run('hashsum',hash,tiny,binary=reference));sums[hash]=sumfile
                same('checksum',hash,sumfile,tiny);same('check',sumfile,tiny,'--checkfile',hash)
                same('hashsum',hash,tiny,'--checkfile',sumfile,'--base64','--output-file',root/'must-not-create');assert not (root/'must-not-create').exists()
                if hash in ('md5','sha1'):same(hash+'sum',tiny,'-C',sumfile)
                passed.append(hash+' checksum/check/hashsum checkfile aliases share upstream success semantics and ignore output-file in check mode')
            corrupt=root/'corrupt';corrupt.mkdir();(corrupt/'file').write_bytes(b'evil');(corrupt/'space file').write_bytes(b'other')
            for hash in HASHES:
                same('hashsum',hash,corrupt,'--checkfile',sums[hash],ok=False);passed.append(hash+' SUM alias catches same-size corruption')
            # Crypt always reports no object hashes, including names-only mode.
            obscured=run('obscure','hashsum-password',binary=reference).decode().strip()
            for names_only in [False,True]:
                config=root/f'crypt-{names_only}.conf';config.write_text(f'[vault]\ntype=crypt\nremote={root/str(names_only)}\npassword={obscured}\nno_data_encryption={str(names_only).lower()}\n')
                run('copy',tiny,'vault:',config=config)
                same('hashsum','md5','vault:',config=config,ok=False);same('hashsum','md5','vault:','--download',config=config)
                for flags in [['--hash'],['--hash-type','md5']]:
                    for binary in [native,reference]:assert all('Hashes' not in x for x in json.loads(run('lsjson','vault:',*flags,config=config,binary=binary)))
                passed.append(f'crypt names_only={names_only}: backend hash unsupported, JSON omits Hashes and download hashes plaintext exactly like upstream')
            cp=port();url=f'http://127.0.0.1:{cp}';db=root/'queue.db'
            def rpc(path,data=None,headers=None):
                req=urllib.request.Request(url+path,data=json.dumps(data).encode() if data is not None else None,headers={'Authorization':'Bearer '+env['RUSTCLONE_CLUSTER_TOKEN'],'Content-Type':'application/json',**(headers or {})});return json.load(urllib.request.urlopen(req,timeout=30))
            def coordinator(binary=native,database=db):
                p=subprocess.Popen([binary,'--config',str(empty),'serve','--listen',f'127.0.0.1:{cp}','--db',str(database),'--lease-seconds','1','--max-attempts','1'],env=env,stdout=log,stderr=log);processes.append(p);deadline=time.monotonic()+25
                while True:
                    try:rpc('/v1/capabilities');return p
                    except OSError:assert p.poll() is None and time.monotonic()<deadline;time.sleep(.05)
            def worker(binary=native):
                p=subprocess.Popen([binary,'--config',str(empty),'worker','--coordinator',url,'--transfers','2','--idle-exit-seconds','1'],env=env,stdout=log,stderr=log);processes.append(p);return p
            coord=coordinator();assert rpc('/v1/capabilities')['extended_hash_submission_protocol']==16
            jobs=[]
            for hash in HASHES:
                if hash in ['md5','sha1','sha256']:continue
                distributed_target=root/'distributed'/hash;shutil.copytree(tiny,distributed_target)
                job=json.loads(run('submit',sums[hash],distributed_target,'--mode','check','--checkfile',hash,'--coordinator',url))['job_id'];jobs.append(job);sums[hash].unlink()
            if previous:
                old=worker(previous);assert old.wait(timeout=30)==0
                assert all(rpc('/v1/jobs/'+job)['done']==0 for job in jobs);passed.append('actual v0.23 SUM-capable worker cannot claim any of the 11 newly versioned algorithms')
                # Ordinary MD5 still works through the old client and Worker.
                old_job=json.loads(run('submit',sums['md5'],tiny,'--mode','check','--checkfile','md5','--coordinator',url,binary=previous))['job_id'];old=worker(previous);run('status',old_job,'--coordinator',url,'--wait');assert old.wait(timeout=30)==0;passed.append('actual v0.23 client and Worker complete a legacy protocol-14 MD5 SUM on the new coordinator')
            else:not_run.append('actual v0.23 compatibility requires --previous-binary')
            stop(coord);coord=coordinator();workers=[worker(),worker()]
            for job in jobs:
                report=run('status',job,'--wait','--combined','-','--coordinator',url);assert sorted(report.splitlines())==[b'= file',b'= space file']
            assert all(p.wait(timeout=30)==0 for p in workers)
            with sqlite3.connect(db) as con:
                for job in jobs:
                    tasks=[json.loads(row[0]) for row in con.execute('SELECT body FROM tasks WHERE job_id=?',(job,))];assert tasks and all(t['transfer']['extended_hashes'] and t['expected_sum'] for t in tasks)
            passed.append('11 algorithm expectations survive deleted SUM inputs, coordinator restart and two independent workers with persisted structured reports')
            # Missing capability and flag cannot publish an incompatible algorithm.
            request={'source':str(sums['md5']),'destination':str(tiny),'mode':'check','transfer':{'check':{'checkfile':'sha512','reports':True}}}
            for header,marker in [('14',True),('16',False)]:
                request['transfer']['extended_hashes']=marker
                try:rpc('/v1/jobs',request,{'X-Rustclone-Submission':header});raise AssertionError('unversioned extended algorithm accepted')
                except urllib.error.HTTPError as e:assert e.code in (400,426)
            passed.append('raw incompatible SUM requests reject missing feature marker or wrong submission protocol')
            stop(coord)
            if previous:
                old_db=root/'old.db';coord=coordinator(previous,old_db);run('submit',sums['md5'],tiny,'--mode','check','--checkfile','sha512','--coordinator',url,ok=False)
                with sqlite3.connect(old_db) as con:assert con.execute('SELECT COUNT(*) FROM jobs').fetchone()[0]==0
                stop(coord);passed.append('new client rejects actual v0.23 coordinator before extended algorithm publication')
        finally:
            for p in reversed(processes):stop(p)
    print(json.dumps({'passed':passed,'not_run':not_run,'algorithms':HASHES,'known_limits':['Real cloud accounts and physical multi-host deployment remain unverified.','Hash listing materializes object lists; it is not the bounded distributed manifest path.','Backend-specific non-MD5 hashes and SFTP shell/disable-hash behavior remain incomplete.','The special none hash sentinel, interactive terminal hyphen behavior and exact logging/exit codes are not fully reproduced.']},ensure_ascii=False,indent=2))


if __name__=='__main__':main()
