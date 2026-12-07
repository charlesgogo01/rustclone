#!/usr/bin/env python3
"""Check report byte/record parity and durable multi-Worker export recovery."""
import argparse,json,os,sqlite3,subprocess,tempfile,threading,time,urllib.error,urllib.parse,urllib.request
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from pathlib import Path
from comparison_e2e import port,stop


def main():
    ap=argparse.ArgumentParser();ap.add_argument('--binary',required=True);ap.add_argument('--rclone',required=True);ap.add_argument('--previous-binary');args=ap.parse_args()
    native=str(Path(args.binary).resolve());reference=str(Path(args.rclone).resolve());previous=str(Path(args.previous_binary).resolve()) if args.previous_binary else None
    if previous:assert subprocess.check_output([previous,'--version'],text=True).strip()=='rustclone 0.20.0'
    env={k:v for k,v in os.environ.items() if not k.startswith(('RCLONE_','AWS_'))};env.update(RUSTCLONE_RCLONE_BIN='/must-not-run-rclone',RUSTCLONE_CLUSTER_TOKEN='check-reports-fixture-token')
    passed=[];not_run=[];known_limits=[];processes=[];servers=[]
    with tempfile.TemporaryDirectory(prefix='check-reports-') as tmp,open(Path(tmp)/'services.log','w') as log:
        root=Path(tmp);config=root/'empty.conf';config.write_text('');p=port();url=f'http://127.0.0.1:{p}';db=root/'queue.db'
        def run(*argv,binary=native,ok=True,settings=config,extra_env=None):
            q=subprocess.run([binary,'--config',str(settings),*map(str,argv)],env=dict(env,**(extra_env or {})),capture_output=True,timeout=180)
            assert (q.returncode==0)==ok,(argv,q.returncode,q.stderr.decode(errors='replace'),(root/'services.log').read_text()[-1200:]);return q.stdout
        def rpc(path,data=None,base=url,headers=None):
            request=urllib.request.Request(base+path,data=json.dumps(data).encode() if data is not None else None,headers={'Authorization':'Bearer '+env['RUSTCLONE_CLUSTER_TOKEN'],'Content-Type':'application/json',**(headers or {})})
            return json.load(urllib.request.urlopen(request,timeout=30))
        def coordinator(binary=native):
            q=subprocess.Popen([binary,'--config',str(config),'serve','--listen',f'127.0.0.1:{p}','--db',str(db),'--lease-seconds','1','--max-attempts','1'],env=env,stdout=log,stderr=log);processes.append(q);end=time.monotonic()+20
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
        flags=['combined','missing-on-src','missing-on-dst','match','differ','error']
        def file_args(directory):
            directory.mkdir();return [arg for flag in flags for arg in ['--'+flag,str(directory/flag)]]
        try:
            source=root/'source';target=root/'target';source.mkdir();target.mkdir()
            for name,data in [('equal',b'good'),('content-different',b'good'),('size-different',b'good'),('source-only',b'good'),('名字 [1] %2F',b'good')]:
                (source/name).write_bytes(data)
            for name,data in [('equal',b'good'),('content-different',b'evil'),('size-different',b'longer'),('target-only',b'extra'),('名字 [1] %2F',b'good')]:
                (target/name).write_bytes(data)
            for options in [[],['--one-way'],['--size-only'],['--download'],['--download','--size-only'],['--include','equal']]:
                results=[]
                for binary,label in [(native,'rust'),(reference,'go')]:
                    directory=root/(label+str(len(passed)));argv=file_args(directory)
                    run('check',source,target,*options,*argv,binary=binary,ok='--include' in options)
                    results.append({flag:sorted((directory/flag).read_bytes().splitlines()) for flag in flags})
                assert results[0]==results[1],(options,results)
                passed.append('all six report files match actual upstream records: '+str(options))
            for flag in flags:
                a=run('check',source,target,'--'+flag,'-',ok=False)
                b=run('check',source,target,'--'+flag,'-',binary=reference,ok=False)
                assert sorted(a.splitlines())==sorted(b.splitlines()),(flag,a,b)
                passed.append('stdout contains only '+flag+' report records, matching upstream')
            both=[]
            for binary in [native,reference]:
                both.append(sorted(run('check',source,target,'--match','-','--combined','-',binary=binary,ok=False).splitlines()))
            assert both[0]==both[1];passed.append('combined and category stdout reports share output with upstream record multiplicities')
            tiny_src=root/'tiny-src';tiny_dst=root/'tiny-dst';tiny_src.mkdir();tiny_dst.mkdir();raw=' raw 中文 [1] %2F ';(tiny_src/raw).write_bytes(b'good');(tiny_dst/raw).write_bytes(b'good')
            for flag in ['combined','match']:
                a=run('check',tiny_src,tiny_dst,'--'+flag,'-');b=run('check',tiny_src,tiny_dst,'--'+flag,'-',binary=reference);assert a==b
                passed.append('literal whitespace/unicode path bytes match upstream '+flag+' output')
            controls_src=root/'control-src';controls_dst=root/'control-dst';controls_src.mkdir();controls_dst.mkdir();(controls_src/'a\nfile').write_bytes(b'good');(controls_dst/'a\nfile').write_bytes(b'good')
            run('check',controls_src,controls_dst,'--combined','-',ok=False)
            assert run('check',controls_src,controls_dst,'--combined','-',binary=reference)=='= a␊file\n'.encode()
            known_limits.append('Native object_store paths reject newline-containing filenames before reporting; actual upstream accepts them and reports its standard control-character encoding. Full control-character path support remains incomplete.')
            for binary,label in [(native,'rust'),(reference,'go')]:
                stale=root/(label+'-truncated');stale.write_text('stale report');unused=root/(label+'-unused')
                run('check',tiny_src,tiny_dst,'--match',unused,'--match',stale,binary=binary);assert not unused.exists() and stale.read_bytes()==(raw+'\n').encode()
                run('check',tiny_src,tiny_dst,'--differ',stale,binary=binary);assert stale.read_bytes()==b''
                run('check',tiny_src,tiny_dst,'--match=',binary=binary)
            passed.append('report files truncate existing content, repeated flags use final value, and empty paths disable output')
            if os.geteuid()!=0:
                unreadable=root/'unreadable';unreadable.mkdir();(unreadable/'file').write_bytes(b'good');dest=root/'readable';dest.mkdir();(dest/'file').write_bytes(b'good');(unreadable/'file').chmod(0)
                try:
                    for binary in [native,reference]:
                        assert run('check',unreadable,dest,'--combined','-',binary=binary,ok=False)==b'! file\n'
                        assert run('check',unreadable,dest,'--error','-',binary=binary,ok=False)==b'file\n'
                finally:(unreadable/'file').chmod(0o600)
                passed.append('unreadable local content is an error report rather than a content difference, matching upstream')
            else:not_run.append('unreadable local content requires non-root account')
            # A bridge must return a true difference category, not a generic subprocess error.
            legacy=root/'legacy.conf';legacy.write_text('[disk]\ntype=local\n');bridge=root/'bridge';bridge.mkdir();(bridge/'equal').write_bytes(b'evil')
            mixed=root/'bridge.toml';mixed.write_text(f'rclone_config={json.dumps(str(legacy))}\n[bridges.legacy]\npath={json.dumps("disk:"+str(bridge))}\n')
            assert run('check',source/'equal','legacy:','--combined','-',settings=mixed,extra_env={'RUSTCLONE_RCLONE_BIN':reference},ok=False)==b'* equal\n'
            passed.append('explicit bridge hash mismatch produces the same differ category as native checks')
            if previous:
                coord=coordinator(previous);run('submit',source,target,'--mode','check','--coordinator',url,ok=False)
                with sqlite3.connect(db) as c:assert c.execute('SELECT COUNT(*) FROM jobs').fetchone()[0]==0
                old_export_source=root/'old-export-src';old_export_target=root/'old-export-dst';old_export_source.mkdir();old_export_target.mkdir();(old_export_source/'file').write_bytes(b'good');(old_export_target/'file').write_bytes(b'good')
                old_export_job=json.loads(run('submit',old_export_source,old_export_target,'--mode','check','--coordinator',url,binary=previous))['job_id'];old_export_worker=worker(previous,True);assert old_export_worker.wait(timeout=10)==0
                untouched=root/'untouched';untouched.write_text('keep');run('status',old_export_job,'--combined',untouched,'--coordinator',url,ok=False);assert untouched.read_text()=='keep';stop(coord)
                passed.append('actual v0.20 coordinator rejects structured submissions and exports before creating report outputs')
            else:not_run.append('actual v0.20 coordinator/client/Worker checks')
            coord=coordinator();many_src=root/'many-src';many_dst=root/'many-dst';many_src.mkdir();many_dst.mkdir()
            for n in range(520):
                name=f'file-{n:03}';(many_src/name).write_bytes(b'good')
                if n!=2:(many_dst/name).write_bytes(b'evil' if n==0 else b'good')
            job=json.loads(run('submit',many_src,many_dst,'--mode','check','--coordinator',url))['job_id']
            old_headers={'X-Rustclone-Protocol':'4','X-Rustclone-Transfer':'1','X-Rustclone-Check':'1'}
            assert rpc('/v1/claim',{},headers=old_headers)['lease'] is None
            if previous:
                old_src=root/'old-src';old_dst=root/'old-dst';old_src.mkdir();old_dst.mkdir();(old_src/'file').write_bytes(b'good');(old_dst/'file').write_bytes(b'good')
                legacy_job=json.loads(run('submit',old_src,old_dst,'--mode','check','--coordinator',url,binary=previous))['job_id'];old_worker=worker(previous,True);assert old_worker.wait(timeout=10)==0
                assert rpc('/v1/jobs/'+legacy_job)['state']=='succeeded'
                with sqlite3.connect(db) as c:assert c.execute('SELECT SUM(attempts) FROM tasks WHERE job_id=?',(job,)).fetchone()[0]==0
                passed.append('actual v0.20 client/Worker completes legacy checks while new structured tasks remain unclaimed')
            stop(coord);coord=coordinator();workers=[worker(),worker()]
            status=json.loads(run('status',job,'--wait','--coordinator',url,ok=False));assert (status['done'],status['failed'],status['pending'])==(518,2,0),status
            for w in workers:stop(w)
            stop(coord);coord=coordinator()
            reports=root/'distributed';argv=file_args(reports);run('status',job,'--coordinator',url,*argv,ok=False)
            expected=root/'expected';go_args=file_args(expected);run('check',many_src,many_dst,*go_args,binary=reference,ok=False)
            for flag in flags:assert sorted((reports/flag).read_bytes().splitlines())==sorted((expected/flag).read_bytes().splitlines()),flag
            page=rpc('/v1/jobs/'+job+'/checks?after=0');assert len(page['entries'])==256 and page['next'] is not None
            output=run('status',job,'--combined','-','--coordinator',url,ok=False);assert len(output.splitlines())==520 and not output.startswith(b'{')
            passed.append('520 check results survive two Workers and coordinator restart; bounded-page exports match all six actual upstream reports')
            # Inject retry after the first page. Output files must remain untouched.
            state={'trigger':True};proxy_port=port();proxy_url=f'http://127.0.0.1:{proxy_port}'
            class Proxy(BaseHTTPRequestHandler):
                def log_message(self,*args):pass
                def do_GET(self):
                    request=urllib.request.Request(url+self.path,headers={k:v for k,v in self.headers.items() if k.lower() not in ('host','connection')})
                    try:r=urllib.request.urlopen(request,timeout=30)
                    except urllib.error.HTTPError as e:r=e
                    body=r.read()
                    if state['trigger'] and '/checks?' in self.path and 'after=0' in self.path:
                        state['trigger']=False;rpc('/v1/jobs/'+job+'/retry',{})
                    self.send_response(r.status);self.send_header('Content-Type','application/json');self.send_header('Content-Length',str(len(body)));self.end_headers();self.wfile.write(body)
            server=ThreadingHTTPServer(('127.0.0.1',proxy_port),Proxy);servers.append(server);threading.Thread(target=server.serve_forever,daemon=True).start()
            sentinel=root/'sentinel';sentinel.write_text('original report');run('status',job,'--combined',sentinel,'--coordinator',proxy_url,ok=False);assert sentinel.read_text()=='original report'
            assert state['trigger'] is False
            passed.append('retry between export pages invalidates the generation and preserves pre-existing report files')
            (many_dst/'file-000').write_bytes(b'good');(many_dst/'file-002').write_bytes(b'good');workers=[worker(),worker()]
            status=json.loads(run('status',job,'--wait','--combined',sentinel,'--coordinator',url));assert status['state']=='succeeded' and sentinel.read_text().count('\n')==520
            assert all(line.startswith('= ') for line in sentinel.read_text().splitlines())
            assert rpc('/v1/jobs/'+job+'/checks?after=0')['generation']==1
            passed.append('retry repairs failed checks, preserves completed matches, and exports one coherent new-generation report')
        finally:
            for q in reversed(processes):stop(q)
            for server in servers:server.shutdown();server.server_close()
    print(json.dumps({'passed':passed,'not_run':not_run,'known_limits':known_limits,'reference':'actual Rclone v1.76.0','scope':'native local plus explicit bridge; real coordinators/Workers; bounded HTTP pages and injected retry during export'},ensure_ascii=False,indent=2))


if __name__=='__main__':main()
