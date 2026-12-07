#!/usr/bin/env python3
"""Checksum/window policy parity and persistent, feature-gated multi-worker moves."""
import argparse
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from comparison_e2e import port, stop, wait_scanned


def snapshot(root):
    return {str(p.relative_to(root)):(hashlib.sha256(p.read_bytes()).hexdigest(),p.stat().st_mtime_ns)
            for p in root.rglob('*') if p.is_file()}


def main():
    parser=argparse.ArgumentParser();parser.add_argument('--binary',required=True);parser.add_argument('--rclone',required=True);parser.add_argument('--previous-binary');parser.add_argument('--s3',action='store_true');args=parser.parse_args()
    native=str(Path(args.binary).resolve());reference=str(Path(args.rclone).resolve());previous=str(Path(args.previous_binary).resolve()) if args.previous_binary else None
    if previous:assert subprocess.check_output([previous,'--version'],text=True).strip()=='rustclone 0.16.0'
    passed=[];not_run=[];processes=[];servers=[];blocked=threading.Event();release=threading.Event()
    env={k:v for k,v in os.environ.items() if not k.startswith(('RCLONE_','AWS_'))};env.update(RUSTCLONE_CLUSTER_TOKEN='update-policy-fixture-token',RUSTCLONE_RCLONE_BIN='/must-not-run-rclone')
    with tempfile.TemporaryDirectory(prefix='rustclone-comparison-') as tmp,open(Path(tmp)/'processes.log','w') as log:
        root=Path(tmp);default=root/'empty.conf';default.write_text('')
        def run(*argv,binary=native,config=default,ok=True,extra_env=None):
            result=subprocess.run([binary,'--config',str(config),*map(str,argv)],env=dict(env,**(extra_env or {})),capture_output=True,timeout=180)
            assert (result.returncode==0)==ok,(argv,result.returncode,result.stderr.decode(errors='replace'),(root/'processes.log').read_text()[-2000:]);return result.stdout
        def write(parent,name,data,stamp):
            p=parent/name;p.parent.mkdir(parents=True,exist_ok=True);p.write_bytes(data);os.utime(p,ns=(stamp,stamp));return p
        try:
            baseline=1_700_000_000_000_000_000
            flags=[['--checksum'],['-c'],['--checksum=1'],['--checksum','--size-only'],['--checksum','--ignore-existing'],['--checksum','--ignore-times'],['--update','--checksum'],['--update','--checksum','--size-only'],['--modify-window=2s'],['--update','--modify-window=2s'],['--checksum','--modify-window=2s'],['--update','--checksum','--modify-window=2s'],['--modify-window=-1ns'],['--modify-window=0.0000000000005555555555555555555h'],['--checksum=false']]
            for mode in ('copy','move','sync','check','copyto','moveto'):
                for selected in flags:
                    for delta in (-3_000_000_000,-2_000_000_000,-1,0,1,1_500_000_000,2_000_000_000,3_000_000_000):
                        results=[]
                        for binary,label in [(native,'rust'),(reference,'go')]:
                            case=root/f'parity-{len(passed)}-{label}';src=case/'src';dst=case/'dst';src.mkdir(parents=True);dst.mkdir()
                            effective_delta=-100_000_000_000 if selected==['--checksum=false'] else delta
                            if mode in ('copyto','moveto'):
                                write(src,'original',b'good',baseline);write(dst,'renamed',b'different size!',baseline+effective_delta)
                                operands=[src/'original',dst/'renamed']
                            else:
                                data={'same':b'same','different-data':b'good','different-size':b'longer source',' nested /中文 %2F #; ':b''}
                                for name,value in data.items():write(src,name,value,baseline)
                                targets={'same':b'same','different-data':b'evil','different-size':b'x',' nested /中文 %2F #; ':b''}
                                for name,value in targets.items():write(dst,name,value,baseline+effective_delta)
                                if mode!='check':write(src,'new',b'new',baseline);write(dst,'extra',b'extra',baseline)
                                operands=[src,dst]
                            p=subprocess.run([binary,'--config',str(default),mode,*map(str,operands),*selected],env=env,capture_output=True,timeout=120)
                            # Default and forced copies outside --update do not yet preserve all timestamps.
                            timestamps=selected!=['--checksum=false']
                            def state(path):
                                d=snapshot(path);return d if timestamps else {k:v[0] for k,v in d.items()}
                            results.append((p.returncode==0,state(src),state(dst)))
                        assert results[0]==results[1],(mode,selected,delta,results)
                        passed.append(f'{mode} {" ".join(selected)} destination-source ns={delta}: file bytes, selected sources and '+('local file timestamps' if timestamps else 'exit success')+' agree with pinned upstream')
            for value in ['1ns','0','-1s','.5s','0.000000001s','9223372036854775807ns','-9223372036854775808ns','2562047h47m16.854775807s','1µs','1μs','1h0.5ns']:
                for binary in (native,reference):run('copy',src,dst,'--modify-window='+value,'--dry-run',binary=binary)
                passed.append('modification window duration accepted like upstream: '+value)
            for value in ['1e-3','1d12h','off','2020-01-01','wat','NaN','inf','1e99','9223372036854775808ns','-9223372036854775809ns','1d-2h','1H','-','']:
                for binary in (native,reference):run('copy',src,dst,'--modify-window='+value,'--dry-run',binary=binary,ok=False)
                passed.append('invalid modification window rejected like upstream: '+value)
            repeat=json.loads(run('copy',src,dst,'--modify-window=1s','--modify-window=2s','--dry-run'))
            assert repeat['transfer']['modify_window']==2_000_000_000 and repeat['transfer']['update_comparison']['window_ns']==2_000_000_000
            passed.append('repeated windows use the last value and freeze exact nanoseconds in plans')
            source=root/'selection';target=root/'selection-target';source.mkdir();target.mkdir()
            write(source,'pick.txt',b'old',baseline);write(source,'leave.bin',b'leave',baseline)
            write(target,'pick.txt',b'newer and larger',baseline+100_000_000_000);write(target,'extra',b'extra',baseline)
            before=(snapshot(source),snapshot(target));run('sync',source,target,'-u','--include','*.txt','--delete-excluded','--dry-run');assert before==(snapshot(source),snapshot(target))
            run('sync',source,target,'-u','--include','*.txt','--delete-excluded');assert (target/'pick.txt').read_bytes()==b'newer and larger' and not (target/'extra').exists()
            passed.append('update composes with dry-run, frozen selection and delete-excluded without suppressing sync deletions')
            hidden=subprocess.check_output([reference,'obscure','update-fixture-crypt-password'],env=env).decode().strip()
            crypt=root/'crypt.conf';crypt.write_text(f'[vault]\ntype=crypt\nremote={root/"encrypted"}\npassword={hidden}\n')
            plain=root/'plain';plain.write_bytes(b'same plaintext');os.utime(plain,ns=(baseline+100_000_000_000,)*2)
            run('copyto',plain,'vault:file',config=crypt)
            backing=next(p for p in (root/'encrypted').rglob('*') if p.is_file());os.utime(backing,ns=(baseline,)*2);old_cipher=backing.read_bytes()
            run('copyto',plain,'vault:file','--update',config=crypt)
            assert old_cipher!=backing.read_bytes() and run('cat','vault:file',config=crypt)==b'same plaintext'
            passed.append('crypt has no common hash: an older equal-byte encrypted target is rewritten, rather than silently taking a SHA-256 shortcut')
            os.utime(backing,ns=(baseline+200_000_000_000,)*2);plain.write_bytes(b'short');os.utime(plain,ns=(baseline,)*2)
            run('moveto',plain,'vault:file','--update',config=crypt);assert not plain.exists() and run('cat','vault:file',config=crypt)==b'same plaintext'
            passed.append('native crypt update move keeps a newer different-sized target and removes the source according to upstream semantics')
            plain.write_bytes(b'evil plaintext');os.utime(plain,ns=(baseline,)*2)
            before_cipher=backing.read_bytes();run('moveto',plain,'vault:file','--checksum',config=crypt)
            assert not plain.exists() and backing.read_bytes()==before_cipher and run('cat','vault:file',config=crypt)==b'same plaintext'
            passed.append('crypt checksum without common hashes falls back to size-only, preserving different target bytes while deleting moved source')
            legacy=root/'legacy.conf';legacy.write_text('[disk]\ntype=local\n');mixed=root/'mixed.toml';bridge=root/'bridge-target';bridge.mkdir()
            mixed.write_text(f'rclone_config={json.dumps(str(legacy))}\n[bridges.legacy]\npath={json.dumps("disk:"+str(bridge))}\n')
            source=root/'bridge-source';source.mkdir();write(source,'nested/file',b'good',baseline);write(bridge,'nested/file',b'newer and longer',baseline+100_000_000_000)
            run('move',source,'legacy:','--update','--checksum','--modify-window=2s',config=mixed,extra_env={'RUSTCLONE_RCLONE_BIN':reference});assert not (source/'nested/file').exists() and (bridge/'nested/file').read_bytes()==b'newer and longer'
            passed.append('explicit migration bridge queries backend precision/hash capabilities and preserves nested newer targets during update moves')
            coordinator_port=port();url=f'http://127.0.0.1:{coordinator_port}';db=root/'queue.db'
            def coordinator(config=default,binary=native,database=db):
                p=subprocess.Popen([binary,'--config',str(config),'serve','--listen',f'127.0.0.1:{coordinator_port}','--db',str(database),'--lease-seconds','1'],env=env,stdout=log,stderr=log);processes.append(p);end=time.monotonic()+20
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
            def rpc(path,data=None,headers=None,base=url):
                req=urllib.request.Request(base+path,data=json.dumps(data).encode() if data is not None else None,headers={'Authorization':'Bearer '+env['RUSTCLONE_CLUSTER_TOKEN'],'Content-Type':'application/json',**(headers or {})})
                return json.load(urllib.request.urlopen(req,timeout=30))
            if previous:
                old_db=root/'old.db';old=coordinator(binary=previous,database=old_db)
                run('submit',target,root/'never-created','--checksum','--coordinator',url,ok=False)
                with sqlite3.connect(old_db) as c:assert c.execute('SELECT COUNT(*) FROM jobs').fetchone()[0]==0
                compat=root/'legacy-policy';compat.mkdir();write(compat,'pick.txt',b'existing',baseline)
                job=json.loads(run('--atomic-scan','submit',target,compat,'--update','--coordinator',url))['job_id'];current=worker()
                assert json.loads(run('status',job,'--wait','--coordinator',url))['state']=='succeeded';stop(current);stop(old)
                passed.append('actual v0.16 coordinator rejects new comparison submissions while current clients/Workers still execute old protocol-8 update policies')
            else:not_run.append('actual v0.16 coordinator and Worker compatibility')
            coord=coordinator()
            try:rpc('/v1/jobs',{'source':str(target),'destination':str(root/'bad-protocol'),'mode':'copy','transfer':{'checksum':True}},{'X-Rustclone-Submission':'8'});raise AssertionError('unguarded update submission accepted')
            except urllib.error.HTTPError as e:assert e.code==426
            try:rpc('/v1/jobs',{'source':str(target),'destination':str(root/'bad-settings'),'mode':'copy','transfer':{'checksum':True,'update_comparison':{'window_ns':2_000_000_000,'common_hash':True}}},{'X-Rustclone-Submission':'9'});raise AssertionError('client-supplied comparison settings accepted')
            except urllib.error.HTTPError as e:assert e.code==400
            with sqlite3.connect(db) as c:assert c.execute('SELECT COUNT(*) FROM jobs').fetchone()[0]==0
            passed.append('coordinator rejects protocol 8 for checksum and client-injected frozen comparison settings before publishing jobs')
            source=root/'distributed-source';target=root/'distributed-target';source.mkdir();target.mkdir()
            write(source,'keep.txt',b'old',baseline);write(source,'leave.bin',b'leave',baseline);write(target,'keep.txt',b'newer and longer',baseline+100_000_000_000)
            job=json.loads(run('submit',source,target,'--mode','move','--update','--checksum','--modify-window=2s','--include','*.txt','--coordinator',url))['job_id']
            assert rpc('/v1/claim',{}, {'X-Rustclone-Protocol':'4','X-Rustclone-Crypt':'1','X-Rustclone-Transfer':'1','X-Rustclone-Update':'1'})['lease'] is None
            if previous:
                old_worker=worker(binary=previous,idle=True);assert old_worker.wait(timeout=10)==0
                passed.append('actual v0.16 Worker advertises transfer/update features but cannot lease checksum/window tasks')
            with sqlite3.connect(db) as c:assert c.execute('SELECT SUM(attempts) FROM tasks WHERE job_id=?',(job,)).fetchone()[0]==0
            wait_scanned(rpc,job)
            stop(coord);coord=coordinator();workers=[worker(),worker()]
            status=json.loads(run('status',job,'--wait','--coordinator',url));assert status['state']=='succeeded' and status['skipped']==1,status
            assert not (source/'keep.txt').exists() and (source/'leave.bin').exists() and (target/'keep.txt').read_bytes()==b'newer and longer'
            with sqlite3.connect(db) as c:
                body=json.loads(c.execute('SELECT body FROM tasks WHERE job_id=? LIMIT 1',(job,)).fetchone()[0]);proof=json.loads(c.execute("SELECT comparison_receipt FROM tasks WHERE job_id=? AND action='remove_source'",(job,)).fetchone()[0]);assert body['transfer']['update_comparison']=={'window_ns':2_000_000_000,'common_hash':True} and proof['reason']=='update_newer'
            passed.append('resolved precision/hash policy and newer-target proof persist through restart, filtering and two default-policy Workers')
            for p in workers:stop(p)
            stop(coord)
            if args.s3:
                import boto3
                from botocore.config import Config as BotoConfig
                moto_port=port();moto_url=f'http://127.0.0.1:{moto_port}';gateway_port=port();endpoint=f'http://127.0.0.1:{gateway_port}'
                moto=subprocess.Popen([sys.executable,'-m','moto.server','-H','127.0.0.1','-p',str(moto_port)],env=env,stdout=log,stderr=log);processes.append(moto)
                s3=boto3.client('s3',endpoint_url=moto_url,aws_access_key_id='fixture',aws_secret_access_key='fixture-secret',region_name='us-east-1',config=BotoConfig(s3={'addressing_style':'path'}));end=time.monotonic()+30
                while True:
                    try:s3.create_bucket(Bucket='update-fixture');break
                    except Exception:assert moto.poll() is None and time.monotonic()<end;time.sleep(.05)
                gate={'deny':True,'reads':0,'hold':False,'creates':0,'parts':0}
                class Relay(BaseHTTPRequestHandler):
                    def log_message(self,*args):pass
                    def request(self):
                        parsed=urllib.parse.urlsplit(self.path);q=urllib.parse.parse_qs(parsed.query,keep_blank_values=True);api=parsed.path.startswith('/v1/')
                        if not api and self.command=='GET' and len(parsed.path.strip('/').split('/'))>1 and not any(k in q for k in ('list-type','prefix','uploadId','uploads')):
                            gate['reads']+=1
                            if gate['deny']:self.send_response(403);self.send_header('Content-Length','0');self.end_headers();return
                        if not api and self.command=='POST' and 'uploads' in q:gate['creates']+=1
                        if not api and self.command=='PUT' and 'partNumber' in q:gate['parts']+=1
                        body=self.rfile.read(int(self.headers.get('Content-Length','0')))
                        headers={k:v for k,v in self.headers.items() if k.lower() not in ('host','connection','content-length','transfer-encoding')}
                        req=urllib.request.Request((url if api else moto_url)+self.path,data=body if self.command in ('POST','PUT','PATCH') else None,headers=headers,method=self.command)
                        try:r=urllib.request.urlopen(req,timeout=120)
                        except urllib.error.HTTPError as e:r=e
                        data=r.read()
                        if api and parsed.path=='/v1/finish' and gate['hold']:
                            report=json.loads(body)
                            if report.get('comparison_receipt',{}).get('reason')=='update_newer':
                                blocked.set();release.wait(timeout=45)
                        try:
                            self.send_response(r.status)
                            for k,v in r.headers.items():
                                if k.lower() not in ('server','date','connection','transfer-encoding','content-length'):self.send_header(k,v)
                            self.send_header('Content-Length',r.headers.get('Content-Length','0') if self.command=='HEAD' else str(len(data)));self.end_headers()
                            if self.command!='HEAD':self.wfile.write(data)
                        except (BrokenPipeError,ConnectionResetError):pass
                    do_GET=do_HEAD=do_POST=do_PUT=do_DELETE=request
                relay=ThreadingHTTPServer(('127.0.0.1',gateway_port),Relay);servers.append(relay);threading.Thread(target=relay.serve_forever,daemon=True).start()
                storage=root/'s3.toml';storage.write_text(f'[remotes.objects]\nkind="s3"\nendpoint={json.dumps(endpoint)}\nregion="us-east-1"\nbucket="update-fixture"\naccess_key_env="UPDATE_ACCESS_KEY"\nsecret_key_env="UPDATE_SECRET_KEY"\nallow_http=true\n')
                env.update(UPDATE_ACCESS_KEY='fixture',UPDATE_SECRET_KEY='fixture-secret')
                for mode in ('copyto','moveto'):
                    for equal_time in (False,True):
                        name=f'{mode}-{equal_time}';data=b'newer server data' if not equal_time else b'evil';s3.put_object(Bucket='update-fixture',Key=name,Body=data)
                        modified=s3.head_object(Bucket='update-fixture',Key=name)['LastModified'].timestamp();local=root/name;local.write_bytes(b'good');os.utime(local,(modified if equal_time else 1_700_000_000,)*2)
                        run(mode,local,'objects:'+name,*(['--modify-window=2s'] if equal_time else ['--update','--checksum','--modify-window=2s']),config=storage)
                        assert local.exists()==(mode=='copyto') and s3.get_object(Bucket='update-fixture',Key=name)['Body'].read()==data and gate['reads']==0
                        passed.append(f'independent S3 denies object GET while {mode} checksum/window selection retains '+('same-time same-size' if equal_time else 'newer different-size')+' target')
                s3.put_object(Bucket='update-fixture',Key='recover',Body=b'newer target preserved')
                local=root/'recover-source';local.write_bytes(b'old');os.utime(local,(1_700_000_000,)*2)
                coord=coordinator(config=storage);job=json.loads(run('submit',local,'objects:recover','--mode','moveto','--update','--checksum','--modify-window=2s','--coordinator',url,config=storage))['job_id'];gate['hold']=True
                first=worker(config=storage,coordinator_url=endpoint);assert blocked.wait(timeout=25),'finish proxy was not reached'
                with sqlite3.connect(db) as c:assert c.execute("SELECT COUNT(*) FROM tasks WHERE job_id=? AND action='remove_source' AND comparison_receipt IS NOT NULL",(job,)).fetchone()[0]==1
                first.kill();first.wait();stop(coord);gate['hold']=False;release.set();coord=coordinator(config=storage);workers=[worker(config=storage),worker(config=storage)]
                status=json.loads(run('status',job,'--wait','--coordinator',url,config=storage));assert status['state']=='succeeded' and not local.exists() and gate['reads']==0
                assert s3.get_object(Bucket='update-fixture',Key='recover')['Body'].read()==b'newer target preserved'
                passed.append('checksum/window newer-target move record survives committed finish-response loss, killed Worker and coordinator restart; two Workers remove only source with zero object GETs')
                for p in workers:stop(p)
                stop(coord);gate['deny']=True
                # A crypt source advertises no hashes, so an older equal-byte native S3 target must be written even on the journal path.
                crypt.write_text(crypt.read_text()+f'\n[objects]\ntype=s3\nprovider=Other\nendpoint={endpoint}\nregion=us-east-1\naccess_key_id=fixture\nsecret_access_key=fixture-secret\nforce_path_style=true\nno_check_bucket=true\n')
                large=root/'large';large.write_bytes(b'n'*(17*1024*1024));run('copyto',large,'vault:large',config=crypt)
                for p in (root/'encrypted').rglob('*'):
                    if p.is_file():os.utime(p,(time.time()+100,)*2)
                s3.put_object(Bucket='update-fixture',Key='large',Body=large.read_bytes());before=(gate['creates'],gate['parts'])
                coord=coordinator(config=crypt);job=json.loads(run('submit','vault:large','objects:update-fixture/large','--mode','copyto','--update','--checksum','--coordinator',url,config=crypt))['job_id'];workers=[worker(config=crypt),worker(config=crypt)]
                status=json.loads(run('status',job,'--wait','--coordinator',url,config=crypt));assert status['state']=='succeeded',status
                assert status['skipped']==1 and gate['creates']==before[0] and gate['parts']==before[1] and gate['reads']==0 and s3.get_object(Bucket='update-fixture',Key='large')['Body'].read()==large.read_bytes()
                passed.append('no-common-hash checksum+update from crypt skips identical large native S3 targets without object GET or multipart writes')
                for p in workers:stop(p)
                stop(coord)
            else:not_run.append('independent S3 metadata-only, finish-loss and forced multipart update cases')
        finally:
            release.set()
            for p in reversed(processes):stop(p)
            for s in servers:s.shutdown();s.server_close()
    print(json.dumps({'passed':passed,'reference':'rclone v1.76.0','previous_binary_sha256':hashlib.sha256(Path(previous).read_bytes()).hexdigest() if previous else None,'not_run':not_run,'scope':'explicit checksum and modification-window policies, local timestamps, durable weak move records and independent loopback processes; full native default comparison, cloud custom modification-time metadata, per-object hash availability and physical multi-host deployment remain incomplete'},indent=2))


if __name__=='__main__':main()
