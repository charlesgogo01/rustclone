#!/usr/bin/env python3
"""Streaming planning, atomic activation, crash recovery and measured coordinator RSS."""
import argparse
from collections import defaultdict
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
import json
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from xml.sax.saxutils import escape


def stop(p,kill=False):
    if p.poll() is None:
        p.kill() if kill else p.terminate()
        try:p.wait(timeout=5)
        except subprocess.TimeoutExpired:p.kill();p.wait()


def port():
    with socket.socket() as s:s.bind(('127.0.0.1',0));return s.getsockname()[1]


def wait(fn,timeout=40):
    end=time.monotonic()+timeout
    while time.monotonic()<end:
        result=fn()
        if result:return result
        time.sleep(.05)
    raise AssertionError('fixture condition timed out')


def rss(pid):
    value=subprocess.check_output(['ps','-o','rss=','-p',str(pid)],text=True).strip();return int(value)*1024


def main():
    parser=argparse.ArgumentParser();parser.add_argument('--binary',required=True);parser.add_argument('--rclone',required=True);parser.add_argument('--objects',type=int,default=200000);args=parser.parse_args();native=str(Path(args.binary).resolve());reference=str(Path(args.rclone).resolve());assert args.objects>=5000
    passed=[];processes=[];gates=[];measurements={}
    with tempfile.TemporaryDirectory(prefix='manifest-e2e-') as temporary:
        root=Path(temporary);log=(root/'processes.log').open('w');counts={'crash':4000,'failure':4000,'duplicate':4000,'large':args.objects,'check':3};requests=defaultdict(int);lock=threading.Lock();active=[None]
        class Service(BaseHTTPRequestHandler):
            def log_message(self,*args):pass
            def response(self,code,body=b''):
                self.send_response(code);self.send_header('Content-Type','application/xml');self.send_header('Content-Length',str(len(body)));self.end_headers()
                try:
                    if self.command!='HEAD':self.wfile.write(body)
                except (BrokenPipeError,ConnectionResetError):pass
            def do_HEAD(self):self.response(404)
            def do_PUT(self):
                with lock:requests['PUT']+=1
                self.response(500)
            def do_GET(self):
                query=urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query,keep_blank_values=True);prefix=query.get('prefix',[''])[0];name=prefix.strip('/');offset=int(query.get('continuation-token',['0'])[0])
                with lock:requests[name]+=1;gate=active[0]
                if gate and gate['prefix']==name and offset>=1000 and not gate['used']:
                    gate['used']=True;gate['reached'].set();gate['release'].wait(120)
                if name=='failure' and offset>=2000:return self.response(403,b'<Error><Code>AccessDenied</Code><Message>injected late listing failure</Message></Error>')
                if name in counts:
                    total=counts[name];end=min(offset+1000,total);indices=list(range(offset,end))
                    if name=='duplicate' and offset==1000:indices[0]=999
                    rows=[(f'{prefix}file-{i:09}',i%3) for i in indices];token=str(end) if end<total else None
                elif name.endswith('-target'):
                    rows=[(prefix+'file-000000000',0),(prefix+'extra-a',1),(prefix+'extra-b',2)];token=None
                else:rows=[];token=None
                entries=''.join(f'<Contents><Key>{escape(key)}</Key><Size>{size}</Size><LastModified>2026-01-01T00:00:00Z</LastModified><ETag>"fixture"</ETag></Contents>' for key,size in rows)
                body=f'<ListBucketResult><Name>fixture</Name><Prefix>{escape(prefix)}</Prefix><KeyCount>{len(rows)}</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>{str(token is not None).lower()}</IsTruncated>{"<NextContinuationToken>"+token+"</NextContinuationToken>" if token else ""}{entries}</ListBucketResult>'.encode();self.response(200,body)
        service=ThreadingHTTPServer(('127.0.0.1',0),Service);service.daemon_threads=True;thread=threading.Thread(target=service.serve_forever,daemon=True);thread.start()
        env={k:v for k,v in os.environ.items() if not k.startswith(('RCLONE_','AWS_'))};env.update(RUSTCLONE_CLUSTER_TOKEN='manifest-fixture-cluster-token',RUSTCLONE_RCLONE_BIN=str(root/'must-not-run-rclone'))
        rclone_config=root/'rclone.conf';rclone_config.write_text('')
        config=root/'config.toml';config.write_text(f'''rclone_config={json.dumps(str(rclone_config))}
[remotes.blob]
kind="s3"
bucket="fixture"
region="us-east-1"
endpoint="http://127.0.0.1:{service.server_port}"
allow_http=true
unsigned=true
''');db=root/'queue.db';base=f'http://127.0.0.1:{port()}'
        def api(path,body=None,expected=200,headers=None):
            req=urllib.request.Request(base+path,data=json.dumps(body).encode() if body is not None else None,headers={'Authorization':'Bearer '+env['RUSTCLONE_CLUSTER_TOKEN'],'Content-Type':'application/json','X-Rustclone-Protocol':'4',**(headers or {})})
            try:
                with urllib.request.urlopen(req,timeout=10) as r:code=r.status;data=r.read()
            except urllib.error.HTTPError as e:code=e.code;data=e.read()
            assert code==expected,(path,code,data);return json.loads(data) if code==200 else data
        def run(*argv,ok=True):
            p=subprocess.run([native,'--atomic-scan','--config',str(config),*map(str,argv)],env=env,capture_output=True,timeout=300);assert (p.returncode==0)==ok,(argv,p.stderr.decode(errors='replace'),(root/'processes.log').read_text()[-4000:]);return p.stdout
        def coordinator():
            p=subprocess.Popen([native,'--atomic-scan','--config',str(config),'serve','--listen',base[7:],'--db',str(db),'--lease-seconds','2'],env=env,stdout=log,stderr=log);processes.append(p)
            def ready():
                try:return api('/v1/capabilities')
                except OSError:return False
            wait(ready);return p
        def rows(name):
            with sqlite3.connect(db) as c:
                rows=c.execute('SELECT id,plan,state FROM jobs').fetchall()
                for id,plan,state in reversed(rows):
                    if json.loads(plan)['source']['root']==name:return id,state,c.execute('SELECT count(*),sum(attempts) FROM tasks WHERE job_id=?',(id,)).fetchone()
        def start(name,mode='sync'):
            gate={'prefix':name,'used':False,'reached':threading.Event(),'release':threading.Event()};gates.append(gate);active[0]=gate
            p=subprocess.Popen([native,'--atomic-scan','--config',str(config),'submit',f'blob:{name}/',f'blob:{name}-target/','--mode',mode,'--coordinator',base],env=env,stdout=subprocess.PIPE,stderr=subprocess.PIPE);processes.append(p);assert gate['reached'].wait(40),(root/'processes.log').read_text();return p,gate
        try:
            coord=coordinator();pending,gate=start('crash');id,state,(count,attempts)=wait(lambda:rows('crash') if rows('crash') and rows('crash')[2][0]>=128 else None)
            assert state=='planning' and attempts==0 and api('/v1/claim',{})['lease'] is None
            secondary=subprocess.Popen([native,'--atomic-scan','--config',str(config),'serve','--listen',f'127.0.0.1:{port()}','--db',str(db)],env=env,stdout=log,stderr=log);processes.append(secondary)
            try:secondary.wait(timeout=5)
            except subprocess.TimeoutExpired:raise AssertionError('another coordinator was allowed to own the same queue')
            assert secondary.returncode!=0 and rows('crash')[1]=='planning',(root/'processes.log').read_text()
            passed.append('a second coordinator for the same canonical queue file is rejected before recovery can cancel an active scan')
            # A reservation exists while source scanning is still in flight.
            run('submit','blob:crash/','blob:crash-target/sub/','--coordinator',base,ok=False)
            stop(coord,True);pending.wait(timeout=15);gate['release'].set();coord=coordinator();assert api('/v1/jobs/'+id)['state']=='cancelled' and api('/v1/claim',{})['lease'] is None
            passed.append('partial source batches are durable but unclaimable; overlapping targets are reserved during scanning, and restart cancels an interrupted unpublished job')
            active[0]=None
            for name in ('failure','duplicate'):
                run('submit',f'blob:{name}/',f'blob:{name}-target/','--mode','sync','--coordinator',base,ok=False)
                id,state,(count,attempts)=rows(name);assert state=='cancelled' and count>=128 and attempts==0 and api('/v1/claim',{})['lease'] is None,(name,state,count,attempts)
                passed.append(name+' after earlier committed scan batches cancels every unpublished task without executing or deleting target data')
            api('/v1/jobs',{'source':'blob:check/','destination':'blob:check-target/','mode':'check'},expected=400);assert rows('check')[1]=='cancelled'
            passed.append('legacy check requests without a semantics marker still reject extras before activating staged tasks')
            checked=json.loads(run('submit','blob:check/','blob:check-target/','--mode','check','--coordinator',base));assert checked['tasks']==5
            with sqlite3.connect(db) as c:
                actions=c.execute('SELECT action,count(*) FROM tasks WHERE job_id=? GROUP BY action',(checked['job_id'],)).fetchall();assert dict(actions)=={'check':3,'check_extra':2}
            assert rows('check')[1]=='running' and api('/v1/claim',{})['lease'] is None
            api('/v1/jobs/'+checked['job_id']+'/cancel',{'workers_stopped':True})
            passed.append('new check manifests atomically publish three source checks and two destination-extra checks; legacy Workers cannot claim them')
            checked=json.loads(run('submit','blob:check/','blob:check-target/','--mode','check','--one-way','--coordinator',base));assert checked['tasks']==3
            api('/v1/jobs/'+checked['job_id']+'/cancel',{'workers_stopped':True})
            passed.append('one-way check manifests omit destination-only objects without cancelling their source checks')
            # Measure the coordinator, not this independent XML fixture process.
            baseline=rss(coord.pid);pending,gate=start('large');id,state,_=rows('large');assert state=='planning'
            worker=subprocess.Popen([native,'--atomic-scan','--config',str(config),'worker','--coordinator',base,'--idle-exit-seconds','1','--transfers','1'],env=env,stdout=log,stderr=log);processes.append(worker);worker.wait(timeout=15);assert worker.returncode==0,(root/'processes.log').read_text()
            start_time=time.monotonic();peak=baseline;gate['release'].set();latencies=[]
            while pending.poll() is None:
                peak=max(peak,rss(coord.pid));t=time.monotonic();claimed=api('/v1/claim',{})['lease'];latencies.append(time.monotonic()-t)
                if claimed:assert api('/v1/jobs/'+id)['state']=='running'
                time.sleep(.05)
            stdout,stderr=pending.communicate(timeout=5);assert pending.returncode==0,(stderr,(root/'processes.log').read_text()[-3000:]);published=json.loads(stdout)
            expected_bytes=(args.objects//3)*3+sum(range(args.objects%3));assert published['tasks']==args.objects+2 and published['bytes']==expected_bytes
            status=api('/v1/jobs/'+published['job_id']);assert status['state']=='running' and status['pending']+status['running']==args.objects+2
            with sqlite3.connect(db) as c:
                plan=json.loads(c.execute('SELECT plan FROM jobs WHERE id=?',(published['job_id'],)).fetchone()[0]);assert plan['tasks']==[] and plan['bytes']==expected_bytes
                assert c.execute('select count(*) from manifest_keys where job_id=? and side=0',(published['job_id'],)).fetchone()[0]==args.objects
                assert c.execute('select count(*) from tasks where job_id=? and action=\'delete\'',(published['job_id'],)).fetchone()[0]==2
            assert peak-baseline<128*1024*1024,(baseline,peak)
            measurements={'objects':args.objects,'baseline_rss_bytes':baseline,'peak_sampled_rss_bytes':peak,'increase_bytes':peak-baseline,'sampled_claim_max_seconds':max(latencies,default=0),'scan_seconds_after_gate':time.monotonic()-start_time,'rss_scope':'sampled coordinator process RSS; synthetic paginated S3 metadata; not a universal production bound'}
            api('/v1/jobs/'+published['job_id']+'/cancel',{'workers_stopped':True});assert requests['PUT']==0
            passed.append('large paginated source and destination manifests are written in bounded batches; SQLite anti-joins create only the two extra-target deletions before atomic activation')
            passed.append('coordinator sampled RSS stays within 128 MiB of baseline for the recorded large manifest; claim RPCs stay available and no Worker executes unpublished work')
            # A large SUM is staged on disk and atomically turned into read-only tasks.
            sum_file=root/'LARGE-SUMS';sum_target=root/'sum-empty';sum_target.mkdir()
            with sum_file.open('w') as output:
                for n in range(args.objects):output.write('0'*32+f'  file-{n:09}\n')
            baseline_sum=rss(coord.pid);peak_sum=baseline_sum;sum_latencies=[];observed_sum_planning=False
            sum_process=subprocess.Popen([native,'--atomic-scan','--config',str(config),'submit',str(sum_file),str(sum_target),'--mode','check','--checkfile','md5','--coordinator',base],env=env,stdout=subprocess.PIPE,stderr=subprocess.PIPE);processes.append(sum_process)
            while sum_process.poll() is None:
                peak_sum=max(peak_sum,rss(coord.pid));t=time.monotonic();claimed=api('/v1/claim',{},headers={'X-Rustclone-Transfer':'1','X-Rustclone-Check':'1','X-Rustclone-Check-Reports':'1','X-Rustclone-Sum-Checks':'1'})['lease'];sum_latencies.append(time.monotonic()-t)
                with sqlite3.connect(db) as c:
                    c.execute('BEGIN')
                    current=c.execute("SELECT id,state FROM jobs WHERE json_extract(plan,'$.transfer.check.checkfile')='md5' ORDER BY rowid DESC LIMIT 1").fetchone()
                    if current and current[1]=='planning':
                        assert c.execute('SELECT COALESCE(SUM(attempts),0) FROM tasks WHERE job_id=?',(current[0],)).fetchone()[0]==0
                        observed_sum_planning=True
                    if claimed:assert current and current[1]=='running'
                time.sleep(.02)
            out,err=sum_process.communicate(timeout=5);assert sum_process.returncode==0,(err,(root/'processes.log').read_text()[-2000:]);sum_job=json.loads(out)
            assert sum_job['tasks']==args.objects and sum_job['bytes']==0 and observed_sum_planning
            with sqlite3.connect(db) as c:
                assert c.execute("SELECT COUNT(*) FROM tasks WHERE job_id=? AND action='sum_missing'",(sum_job['job_id'],)).fetchone()[0]==args.objects
                assert c.execute('SELECT COUNT(*) FROM sum_entries WHERE job_id=?',(sum_job['job_id'],)).fetchone()[0]==0
                plan=json.loads(c.execute('SELECT plan FROM jobs WHERE id=?',(sum_job['job_id'],)).fetchone()[0]);assert plan['tasks']==[]
            assert peak_sum-baseline_sum<128*1024*1024,(baseline_sum,peak_sum)
            measurements['sum_manifest']={'objects':args.objects,'baseline_rss_bytes':baseline_sum,'peak_sampled_rss_bytes':peak_sum,'increase_bytes':peak_sum-baseline_sum,'sampled_claim_max_seconds':max(sum_latencies,default=0),'scope':'sampled coordinator RSS for paginated SUM planning, not a universal production bound'}
            api('/v1/jobs/'+sum_job['job_id']+'/cancel',{'workers_stopped':True})
            passed.append('large SUM parsing, expectation staging, missing-key planning and cache cleanup remain bounded; fully capable Workers cannot claim unpublished tasks and header activation stays atomic')
            # Exercise streaming JSON with the real pinned upstream executable.
            stop(coord);bridge=root/'bridge-source';bridge.mkdir()
            for i in range(1500):(bridge/f'file-{i:05}').write_bytes(str(i).encode())
            config.write_text(config.read_text()+f'\n[bridges.legacy]\npath={json.dumps(str(bridge))}\n');env['RUSTCLONE_RCLONE_BIN']=reference;coord=coordinator();destination=root/'bridge-large'
            published=json.loads(run('submit','legacy:',destination,'--coordinator',base));assert published['tasks']==1500
            with sqlite3.connect(db) as c:assert c.execute('select count(*) from tasks where job_id=?',(published['job_id'],)).fetchone()[0]==1500
            api('/v1/jobs/'+published['job_id']+'/cancel',{'workers_stopped':True})
            passed.append('actual pinned Rclone lsjson is parsed element by element through a bounded channel into a durable bridge manifest')
            content={' raw %2F & #; ':b'raw','中文':b'unicode','empty':b''};destination=root/'bridge-result'
            (bridge/'subset').mkdir()
            for name,data in content.items():(bridge/'subset'/name).write_bytes(data)
            published=json.loads(run('submit','legacy:subset/',destination,'--coordinator',base))
            workers=[subprocess.Popen([native,'--atomic-scan','--config',str(config),'worker','--coordinator',base,'--transfers','1'],env=env,stdout=log,stderr=log) for _ in range(2)];processes.extend(workers)
            assert json.loads(run('status',published['job_id'],'--wait','--coordinator',base))['state']=='succeeded'
            for w in workers:stop(w)
            assert {p.name:p.read_bytes() for p in destination.iterdir()}==content
            passed.append('two actual Workers execute a published native/bridge manifest and preserve raw names and independently checked file bytes')
            stop(coord);fake=root/'fake-rclone';pidfile=root/'fake-child.pid'
            fake.write_text('#!'+sys.executable+'\n'+"""import json,os,sys
from pathlib import Path
if 'backend' in sys.argv and 'features' in sys.argv:
    print(json.dumps({'Precision':1,'Hashes':['md5']}));sys.exit(0)
Path("""+repr(str(pidfile))+""").write_text(str(os.getpid()))
print('[')
for i in range(512):
    if i:print(',')
    print(json.dumps({'Path':f'file-{i:04}','Size':1,'ModTime':'2026-01-01T00:00:00Z'}))
print(']')
if any('broken-json' in arg for arg in sys.argv):
    print('trailing-invalid-json')
else:
    print('injected bridge exit failure',file=sys.stderr)
    sys.exit(7)
""");fake.chmod(0o755);env['RUSTCLONE_RCLONE_BIN']=str(fake);coord=coordinator()
            for name in ('broken-status','broken-json'):
                run('submit','legacy:'+name+'/',root/(name+'-target'),'--coordinator',base,ok=False)
                id,state,(count,attempts)=rows(name);assert state=='cancelled' and count>=128 and attempts==0
                assert api('/v1/claim',{})['lease'] is None
                try:os.kill(int(pidfile.read_text()),0)
                except ProcessLookupError:pass
                else:raise AssertionError('bridge child was not reaped')
                passed.append(name+' after valid JSON elements cancels the unpublished manifest and reaps the bridge process')

        finally:
            for gate in gates:gate['release'].set()
            for p in reversed(processes):stop(p)
            service.shutdown();service.server_close();thread.join();log.close()
    print(json.dumps({'passed':passed,'measurements':measurements,'reference':'rclone v1.76.0','scope':'native streaming planning and optional bridge parsing; independent processes on one physical machine; interrupted scans are cancelled, not resumed'},ensure_ascii=False,indent=2))


if __name__=='__main__':main()
