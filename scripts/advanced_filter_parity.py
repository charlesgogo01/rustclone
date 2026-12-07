#!/usr/bin/env python3
"""Age/hash filters: pinned upstream parity and actual old/new coordinator processes."""
import argparse
from datetime import datetime,timezone,timedelta
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
import json
import hashlib
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.request


def stop(process):
    if process.poll() is None:
        process.terminate()
        try:process.wait(timeout=5)
        except subprocess.TimeoutExpired:process.kill();process.wait()


def port():
    with socket.socket() as s:s.bind(('127.0.0.1',0));return s.getsockname()[1]


def main():
    parser=argparse.ArgumentParser();parser.add_argument('--binary',required=True);parser.add_argument('--rclone',required=True);parser.add_argument('--previous-binary');args=parser.parse_args()
    native,reference=map(lambda x:str(Path(x).resolve()),(args.binary,args.rclone));previous=str(Path(args.previous_binary).resolve()) if args.previous_binary else None;passed=[];processes=[]
    previous_version=subprocess.check_output([previous,'--version'],text=True).strip() if previous else None
    if previous:assert previous_version=='rustclone 0.9.0',previous_version
    with tempfile.TemporaryDirectory(prefix='advanced-filter-') as temporary:
        root=Path(temporary);source=root/'source';source.mkdir();now=time.time();data={}
        names=['recent','old','month','year','future','far-future','zero','dir/nested','dir/中文','É.txt','E\u0301.txt','İ.txt','i.txt','ΟΣ.txt','οσ.txt','ος.txt','Ä.TXT','ä.txt']+[f'group/item-{i:03}.txt' for i in range(40)]
        ages=[300,3*86400,45*86400,400*86400,-3*86400,-400*86400,0,86400*3]
        for i,name in enumerate(names):
            path=source/name;path.parent.mkdir(parents=True,exist_ok=True);content=bytes([i])*((i%4)+1);path.write_bytes(content);data[name]=content
            os.utime(path,(now-ages[i%len(ages)],now-ages[i%len(ages)]))
        midnight=(datetime.fromtimestamp(now,timezone.utc)-timedelta(days=2)).replace(hour=0,minute=0,second=0,microsecond=0).timestamp()
        for name,offset in [('midnight-before',-4*3600),('midnight-after',4*3600)]:
            path=source/name;path.write_bytes(name.encode());os.utime(path,(midnight+offset,midnight+offset))
        # macOS filesystems can coalesce case/NFC aliases; use names and bytes
        # actually stored rather than assuming all input spellings coexist.
        data={str(path.relative_to(source)):path.read_bytes() for path in source.rglob('*') if path.is_file()}
        env={k:v for k,v in os.environ.items() if not k.startswith('RCLONE_')};env.update(TZ='UTC',RUSTCLONE_RCLONE_BIN=str(root/'must-not-run-rclone'),RUSTCLONE_CLUSTER_TOKEN='advanced-filter-fixture-token')
        log=(root/'processes.log').open('w')
        def run(binary,*argv,ok=True):
            result=subprocess.run([binary,*map(str,argv)],env=env,capture_output=True,timeout=120)
            assert (result.returncode==0)==ok,(argv,result.returncode,result.stderr.decode(errors='replace'),(root/'processes.log').read_text()[-3000:]);return result.stdout
        def compare(flags):
            left=sorted(run(native,'ls',source,*flags).splitlines());right=sorted(run(reference,'ls',source,*flags).splitlines());assert left==right,(flags,left,right)
        absolute=(datetime.fromtimestamp(now,timezone.utc)-timedelta(days=2)).replace(microsecond=0)
        age_cases=[['--min-age','1d'],['--max-age','1d'],['--min-age','1d','--max-age','10d'],
            ['--min-age','off'],['--max-age','off'],['--min-age','0'],['--max-age','0'],
            ['--min-age','-1d'],['--max-age','-1d'],['--min-age','1d12h'],['--max-age','1h30m'],
            ['--min-age','+1w'],['--max-age','1M'],['--max-age','1y'],['--min-age','1.5d'],
            ['--min-age','1e3'],['--max-age','1e-2d'],['--min-age','1ns'],['--max-age','1ms'],
            ['--min-age','1us'],['--min-age','1µs'],['--min-age','1μs'],['--max-age','.5h'],
            ['--max-age',absolute.isoformat().replace('+00:00','Z')],['--min-age',absolute.isoformat()],
            ['--max-age',absolute.strftime('%Y-%m-%dT%H:%M:%S')],['--min-age',absolute.strftime('%Y-%m-%d %H:%M:%S')],
            ['--max-age',absolute.strftime('%Y-%m-%d')],['--min-age','1d','--include','*.txt'],
            ['--max-age','10d','--max-depth','1'],['--max-age','10d','--min-size','2B']]
        for flags in age_cases:compare(flags);passed.append('age listing parity: '+' '.join(flags))
        for zone in ('Asia/Shanghai','America/New_York'):
            env['TZ']=zone
            for flags in [['--max-age',absolute.strftime('%Y-%m-%d')],['--min-age',absolute.strftime('%Y-%m-%dT%H:%M:%S')]]:compare(flags)
            passed.append('offset-free dates follow process timezone: '+zone)
        env['TZ']='UTC'
        hash_cases=['0/1','0/3','1/3','2/3','3/3','17/3','0/7','1/7','2/7','3/7','4/7','5/7','6/7','18446744073709551615/1','0/18446744073709551615','@/1']
        for fraction in hash_cases:compare(['--hash-filter',fraction]);passed.append('hash listing parity: '+fraction)
        for flags in [['--hash-filter','1/3','--max-age','10d'],['--hash-filter','2/3','--include','*.txt'],['--hash-filter','0/3','--ignore-case','--include','*.TXT']]:
            compare(flags);passed.append('combined age/hash/rule parity: '+' '.join(flags))
        partitions=[set(line.split(maxsplit=1)[1].decode() for line in run(native,'ls',source,'--hash-filter',f'{i}/3').splitlines()) for i in range(3)]
        assert set.union(*partitions)==set(data) and all(not partitions[i]&partitions[j] for i in range(3) for j in range(i))
        for equivalent in [('É.txt','E\u0301.txt'),('İ.txt','i.txt'),('ΟΣ.txt','οσ.txt'),('Ä.TXT','ä.txt')]:
            if set(equivalent)<=set(data):assert any(set(equivalent)<=group for group in partitions)
        passed.append('all deterministic partitions are disjoint and exhaustive; upstream-compatible Unicode NFC and simple lowercase retain equivalent names together')
        for command,extra in [('size',['--json']),('md5sum',['--download']),('lsf',['--recursive'])]:
            flags=['--hash-filter','1/3','--min-age','1d'];a=run(native,command,source,*extra,*flags);b=run(reference,command,source,*extra,*flags)
            if command=='size':a=json.loads(a);b=json.loads(b);assert (a['count'],a['bytes'])==(b['count'],b['bytes'])
            else:assert sorted(a.splitlines())==sorted(b.splitlines())
            passed.append(command+' shares resolved age/hash selection')
        for command in ('lsjson','lsf'):
            flags=['--dirs-only','--recursive','--min-age','100y'];a=run(native,command,source,*flags);b=run(reference,command,source,*flags)
            if command=='lsjson':assert sorted(row['Path'] for row in json.loads(a))==sorted(row['Path'] for row in json.loads(b))
            else:assert sorted(a.splitlines())==sorted(b.splitlines())
        passed.append('age filters leave directory traversal and directory-only listings unchanged')
        def manifest(path):return {str(p.relative_to(path)):p.read_bytes() for p in path.rglob('*') if p.is_file()}
        cases=[['--min-age','1d'],['--max-age','10d'],['--hash-filter','1/3'],['--hash-filter','2/3','--min-age','1d']]
        for i,flags in enumerate([*cases,*[x+['--delete-excluded'] for x in cases]]):
            left,right=root/f'left-{i}',root/f'right-{i}'
            for dest in (left,right):
                dest.mkdir()
                for name,age in [('extra-old',3*86400),('extra-new',60),('extra-future',-3*86400)]:
                    path=dest/name;path.write_bytes(b'extra');os.utime(path,(now-age,now-age))
            run(native,'sync',source,left,*flags);run(reference,'sync',source,right,*flags);assert manifest(left)==manifest(right),flags
            passed.append('sync deletion parity: '+' '.join(flags))
        files=root/'files.txt';files.write_text('old\n');absent=root/'must-remain-absent'
        invalid=[['--min-age',x] for x in ['NaN','inf','OFF','1d-2h','1d2','1D','1e99','1e99d','bad','2026-02-31']]
        invalid += [['--hash-filter',x] for x in ['-1/2','1/-2','+1/2','1/+2','0/0','1','1/2/3','18446744073709551616/1','0/18446744073709551616']]
        invalid += [['--min-age','10d','--max-age','1d'],['--files-from',files,'--min-age','1d'],['--files-from',files,'--hash-filter','1/3']]
        for flags in invalid:
            for binary in (native,reference):run(binary,'copy',source,absent,*flags,ok=False)
            assert not absent.exists();passed.append('invalid filter rejects before writes: '+' '.join(map(str,flags)).replace(str(files),'FILES'))
        # New filters require an explicit capability before any POST, including move.
        class OldCoordinator(BaseHTTPRequestHandler):
            posts=0
            def log_message(self,*args):pass
            def do_GET(self):
                body=json.dumps({'submission_protocol':3,'move_submission_protocol':4}).encode();self.send_response(200);self.end_headers();self.wfile.write(body)
            def do_POST(self):type(self).posts+=1;self.send_error(500)
        old=ThreadingHTTPServer(('127.0.0.1',0),OldCoordinator);thread=threading.Thread(target=old.serve_forever,daemon=True);thread.start()
        try:
            for flags in [['--min-age','1d'],['--hash-filter','1/3'],['--min-age','1d','--mode','move']]:run(native,'submit',source,absent,'--coordinator',f'http://127.0.0.1:{old.server_port}',*flags,ok=False)
            assert OldCoordinator.posts==0
        finally:old.shutdown();old.server_close();thread.join()
        passed.append('coordinator advertising old filter/move capabilities receives no age/hash submission POST')
        def coordinator(binary,db,base):
            p=subprocess.Popen([binary,'serve','--listen',base[7:],'--db',str(db)],env=env,stdout=log,stderr=log);processes.append(p)
            deadline=time.monotonic()+20
            while True:
                try:urllib.request.urlopen(base+'/v1/capabilities',timeout=.2)
                except urllib.error.HTTPError as e:
                    if e.code==401:return p
                except OSError:pass
                assert p.poll() is None and time.monotonic()<deadline,'coordinator readiness';time.sleep(.05)
        try:
            if previous:
                old_db=root/'old.db';old_base=f'http://127.0.0.1:{port()}';old_process=coordinator(previous,old_db,old_base)
                run(native,'submit',source,absent,'--min-age','1d','--coordinator',old_base,ok=False)
                with sqlite3.connect(old_db) as c:assert c.execute('select count(*) from jobs').fetchone()[0]==0
                old_job=json.loads(run(previous,'submit',source,root/'old-regular','--include','*.txt','--coordinator',old_base))['job_id'];assert old_job
                stop(old_process)
                passed.append('actual v0.9 coordinator rejects new advanced client before queuing while actual legacy-client ordinary filter submissions remain compatible')
            db=root/'queue.db';base=f'http://127.0.0.1:{port()}';coord=coordinator(native,db,base)
            def api(filters,header,expected):
                request=urllib.request.Request(base+'/v1/jobs',data=json.dumps({'source':str(source),'destination':str(absent),'mode':'sync','filters':filters}).encode(),headers={'Authorization':'Bearer '+env['RUSTCLONE_CLUSTER_TOKEN'],'Content-Type':'application/json','X-Rustclone-Submission':header},method='POST')
                try:urllib.request.urlopen(request,timeout=10);raise AssertionError('invalid request accepted')
                except urllib.error.HTTPError as e:assert e.code==expected,(e.code,e.read())
            api({'mod_time_to':'2026-01-01T00:00:00Z'},'3',426)
            api({'hash_filter':{'k':1,'n':3}},'4',426)
            api({'mod_time_from':'bad'},'5',400)
            api({'mod_time_from':'2026-02-01T00:00:00Z','mod_time_to':'2026-01-01T00:00:00Z'},'5',400)
            api({'hash_filter':{'k':1,'n':0}},'5',400)
            api({'hash_filter':{'k':3,'n':3}},'5',400)
            with sqlite3.connect(db) as c:assert c.execute('select count(*) from jobs').fetchone()[0]==0
            passed.append('server validates protocol 5, absolute time bounds and normalized hash partitions before creating any job')
            # The random partition and relative time are fixed by the client, then
            # retained by durable planning. Actual old Workers receive only tasks.
            destination=root/'distributed';job=json.loads(run(native,'--atomic-scan','submit',source,destination,'--min-age','1d','--hash-filter','@/3','--coordinator',base))['job_id']
            with sqlite3.connect(db) as c:
                plan=json.loads(c.execute('select plan from jobs where id=?',(job,)).fetchone()[0]);resolved=plan['filters'];k=resolved['hash_filter']['k'];assert resolved['hash_filter']['n']==3 and 0<=k<3
                assert datetime.fromisoformat(resolved['mod_time_to'])<datetime.now(timezone.utc)-timedelta(hours=23)
                keys={json.loads(row[0])['object']['key'] for row in c.execute('select body from tasks where job_id=?',(job,))}
            expected=set(line.split(maxsplit=1)[1].decode() for line in run(reference,'ls',source,'--min-age','1d','--hash-filter',f'{k}/3').splitlines());assert keys==expected
            legacy_dest=root/'legacy-client';legacy_job=json.loads(run(previous or native,*(['--atomic-scan'] if previous is None else []),'submit',source,legacy_dest,'--include','*.txt','--coordinator',base))['job_id']
            short_source=root/'short-source';short_source.mkdir();(short_source/'eligible-at-submit').write_bytes(b'fixed time selection')
            short_dest=root/'short-dest';short_job=json.loads(run(native,'--atomic-scan','submit',short_source,short_dest,'--max-age','3s','--coordinator',base))['job_id']
            stop(coord);coord=coordinator(native,db,base);time.sleep(4)
            assert run(native,'ls',short_source,'--max-age','3s')==b''
            (short_source/'late-new-file').write_bytes(b'must not discover')
            workers=[subprocess.Popen([binary,'worker','--coordinator',base,'--transfers','2'],env=env,stdout=log,stderr=log) for binary in (native,previous or native)];processes.extend(workers)
            for selected in (job,legacy_job,short_job):assert json.loads(run(native,'status',selected,'--wait','--coordinator',base))['state']=='succeeded'
            assert manifest(destination)=={key:data[key] for key in expected}
            assert manifest(legacy_dest)=={key:value for key,value in data.items() if key.endswith('.txt')}
            assert manifest(short_dest)=={'eligible-at-submit':b'fixed time selection'}
            passed.append('random hash partition and absolute age bound survive coordinator restart; '+('current and actual v0.9 Workers' if previous else 'two current Workers')+' execute the frozen manifest')
            passed.append('a file aging beyond max-age after submission still copies from the frozen plan; a newly created eligible file is never discovered')
            passed.append(('actual v0.9 client' if previous else 'current client')+' submits ordinary filters to the upgraded coordinator without new fields')
            for worker in workers:stop(worker)
            move_source=root/'move-source';move_source.mkdir()
            for name in ('old','recent'):
                path=move_source/name;path.write_bytes(name.encode());os.utime(path,(now-(86400*3 if name=='old' else 60),)*2)
            move_dest=root/'move-dest';move_job=json.loads(run(native,'submit',move_source,move_dest,'--min-age','1d','--hash-filter','0/1','--mode','move','--coordinator',base))['job_id']
            worker=subprocess.Popen([native,'worker','--coordinator',base],env=env,stdout=log,stderr=log);processes.append(worker)
            assert json.loads(run(native,'status',move_job,'--wait','--coordinator',base))['state']=='succeeded'
            assert manifest(move_source)=={'recent':b'recent'} and manifest(move_dest)=={'old':b'old'}
            passed.append('protocol 5 age/hash move retains excluded source files and completes receipt-backed removal for selected files only')
        finally:
            for process in reversed(processes):stop(process)
            log.close()
    print(json.dumps({'passed':passed,'reference':'rclone v1.76.0','previous_binary_version':previous_version,'previous_binary_sha256':hashlib.sha256(Path(previous).read_bytes()).hexdigest() if previous else None,'not_run':[] if previous else ['actual previous coordinator/client/Worker integration; supply --previous-binary rustclone-0.9.0'],'scope':'native age/hash filtering and guarded durable submissions; independent processes on one physical machine'},ensure_ascii=False,indent=2))


if __name__=='__main__':main()
