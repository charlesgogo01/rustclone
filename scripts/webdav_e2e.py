#!/usr/bin/env python3
"""Exercise the Rust-native WebDAV adapter against an independent WsgiDAV server."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--binary',default='target/debug/rustclone')
    parser.add_argument('--rclone')
    parser.add_argument('--server-root')
    parser.add_argument('--port',type=int)
    args=parser.parse_args()
    if args.server_root:
        from wsgidav.wsgidav_app import WsgiDAVApp
        from cheroot.wsgi import Server
        config={'provider_mapping':{'/dav':args.server_root},'simple_dc':{'user_mapping':{'*':{os.environ['DAV_USER']:{'password':os.environ['DAV_PASS']}}}},
                'http_authenticator':{'accept_basic':True,'accept_digest':False,'default_to_digest':False},'verbose':0}
        Server(('127.0.0.1',args.port),WsgiDAVApp(config)).start()
        return
    binary=str(Path(args.binary).resolve()); processes=[];passed=[]
    with tempfile.TemporaryDirectory(prefix='native-webdav-') as tmp:
        root=Path(tmp); server_root=root/'server'; server_root.mkdir()
        with socket.socket() as sock:
            sock.bind(('127.0.0.1',0));port=sock.getsockname()[1]
        endpoint=f'http://127.0.0.1:{port}/dav'
        env=dict(os.environ,DAV_USER='rustclone-test',DAV_PASS='dummy-dav-password',RUSTCLONE_RCLONE_BIN=str(root/'must-not-run-rclone'),RUSTCLONE_CLUSTER_TOKEN='webdav-e2e-cluster-token')
        log=(root/'server.log').open('w')
        server=subprocess.Popen([sys.executable,__file__,'--server-root',str(server_root),'--port',str(port)],env=env,stdout=log,stderr=log);processes.append(server)
        try:
            deadline=time.monotonic()+20
            while True:
                try:
                    urllib.request.urlopen(endpoint+'/',timeout=1)
                except urllib.error.HTTPError as e:
                    if e.code==401:break
                except OSError:pass
                assert server.poll() is None,'WebDAV server failed to start: '+(root/'server.log').read_text()
                assert time.monotonic()<deadline,'WebDAV readiness timeout'
                time.sleep(.05)
            config=root/'native.toml'
            config.write_text(f'[services.dav]\nkind="webdav"\nendpoint="{endpoint}"\nusername_env="DAV_USER"\npassword_env="DAV_PASS"\nallow_http=true\n')
            def run(*argv,extra_env=None,ok=True):
                result=subprocess.run([binary,'--config',str(config),*map(str,argv)],env=env if extra_env is None else dict(env,**extra_env),capture_output=True,timeout=120)
                assert (result.returncode==0)==ok,(argv,result.returncode,result.stderr.decode(errors='replace'))
                return result.stdout
            src=root/'source';(src/'目录').mkdir(parents=True);(src/'folder ').mkdir()
            fixtures={'zero':b'','space [1] %2F.txt':b'literal filename','目录/空 文件':b'hello\0world','large.bin':bytes(range(251))*45000,
                      ' trailing name ':b'preserve whitespace','folder / child & #.txt ':b'XML href and collection whitespace'}
            for key,data in fixtures.items():(src/key).write_bytes(data)
            run('copy',src,'dav:copy-root','--transfers','3')
            run('check','--download',src,'dav:copy-root')
            for key,data in fixtures.items():assert (server_root/'copy-root'/key).read_bytes()==data
            passed.append('native recursive copy with Basic auth, unicode, literal percent sequences, zero bytes and multipart-sized files')
            passed.append('raw leading/trailing whitespace and XML-escaped characters survive files and collection paths')
            # WsgiDAV 4.4.1 unquotes Destination before urlparse and discards
            # semicolon parameters in MOVE. Do not hide that server defect by
            # changing client semantics. Seed this raw name to test reads/listing.
            seeded=server_root/'seeded';seeded.mkdir()
            (seeded/'semi;.txt ').write_bytes(b'semicolon fixture')
            assert run('cat','dav:seeded/semi;.txt ')==b'semicolon fixture'
            run('copy','dav:seeded/',root/'seeded-roundtrip')
            assert (root/'seeded-roundtrip/semi;.txt ').read_bytes()==b'semicolon fixture'
            check_local=root/'check-local';check_local.mkdir();(check_local/'file').write_bytes(b'good')
            check_remote=server_root/'check-hashless';check_remote.mkdir();(check_remote/'file').write_bytes(b'evil')
            run('check',check_local,'dav:check-hashless')
            run('check',check_local,'dav:check-hashless','--download',ok=False)
            run('check',check_local,'dav:check-hashless','--download','--size-only')
            if args.rclone:
                reference=str(Path(args.rclone).resolve());rc_check=root/'check.conf'
                rc_check.write_text(f'[dav]\ntype=webdav\nurl={endpoint}\nuser={env["DAV_USER"]}\npass='+subprocess.check_output([reference,'obscure',env['DAV_PASS']],text=True).strip()+'\n')
                for flags,success in [([],True),(['--download'],False),(['--download','--size-only'],True)]:
                    p=subprocess.run([reference,'--config',str(rc_check),'check',str(check_local),'dav:check-hashless',*flags],env=env,capture_output=True,timeout=120)
                    assert (p.returncode==0)==success,p.stderr
                passed.append('hashless WebDAV default check, download mismatch and size-only priority match actual upstream')
            run('copy','dav:copy-root/',root/'roundtrip')
            run('check','--download',src,root/'roundtrip')
            passed.append('native WebDAV-to-local roundtrip and SHA-256 validation')
            run('copyto','dav:copy-root/space [1] %2F.txt','dav:renamed/deep/new name.bin')
            assert (server_root/'renamed/deep/new name.bin').read_bytes()==fixtures['space [1] %2F.txt']
            content=run('cat','dav:copy-root/目录/空 文件','--offset','-6','--count','3')
            assert content==b'\0wo'
            values=json.loads(run('lsjson','dav:copy-root/','--recursive','--files-only'))
            assert {v['Path'] for v in values}==set(fixtures)
            assert json.loads(run('size','dav:copy-root/','--json'))['bytes']==sum(map(len,fixtures.values()))
            passed.append('native rename, byte-range read, JSON listing and size')
            run('copyto',src/'space [1] %2F.txt','dav:move-source/raw %2F ')
            run('moveto','dav:move-source/raw %2F ','dav:move-target/new name ')
            assert not (server_root/'move-source/raw %2F ').exists()
            assert (server_root/'move-target/new name ').read_bytes()==fixtures['space [1] %2F.txt']
            passed.append('native WebDAV moveto verifies published target before removing the raw-name source')
            (server_root/'copy-root/remote-empty/deep').mkdir(parents=True)
            directories=json.loads(run('lsjson','dav:copy-root/','--recursive','--dirs-only'))
            assert {d['Path'] for d in directories}=={'remote-empty','remote-empty/deep','目录','folder '}
            passed.append('native WebDAV listing retains empty remote collections')
            (server_root/'copy-root/extra').write_bytes(b'delete after successful copy')
            run('sync',src,'dav:copy-root')
            assert not (server_root/'copy-root/extra').exists()
            (server_root/'copy-root/extra').write_bytes(b'preserve on failed source scan')
            run('sync','dav:missing-source/', 'dav:copy-root',ok=False)
            assert (server_root/'copy-root/extra').exists()
            passed.append('sync delete-after and missing-source deletion barrier')
            run('copyto',src/'zero','dav:anonymous-must-fail',extra_env={'DAV_PASS':'wrong'},ok=False)
            assert not (server_root/'anonymous-must-fail').exists()
            assert not list(server_root.rglob('.rustclone-upload-*.partial'))
            passed.append('authentication rejection and remote temporary upload cleanup')

            # Generic WebDAV reports ModTimeNotSupported to upstream: a
            # window without --update falls back to sizes, even far apart.
            for mode in ['copyto','moveto']:
                local=root/('window-'+mode);local.write_bytes(b'good');os.utime(local,(1700000000,)*2)
                remote=server_root/('window-'+mode);remote.write_bytes(b'evil');os.utime(remote,(1700000100,)*2)
                plan=json.loads(run(mode,local,'dav:window-'+mode,'--modify-window=2s','--dry-run'))
                assert plan['transfer']['update_comparison']['time_unavailable']
                run(mode,local,'dav:window-'+mode,'--modify-window=2s')
                assert remote.read_bytes()==b'evil' and local.exists()==(mode=='copyto')
                if args.rclone:
                    ref=str(Path(args.rclone).resolve());hidden=subprocess.check_output([ref,'obscure',env['DAV_PASS']],env=env,text=True).strip()
                    rc=root/'precision.conf';rc.write_text(f'[dav]\ntype=webdav\nurl={endpoint}\nvendor=other\nuser={env["DAV_USER"]}\npass={hidden}\n')
                    counterpart=root/('reference-'+mode);counterpart.write_bytes(b'good');os.utime(counterpart,(1700000000,)*2)
                    result=subprocess.run([ref,'--config',str(rc),mode,str(counterpart),'dav:window-'+mode,'--modify-window=2s'],env=env,capture_output=True)
                    assert result.returncode==0 and remote.read_bytes()==b'evil' and counterpart.exists()==(mode=='copyto'),result.stderr
                passed.append('generic WebDAV '+mode+' window respects unavailable modtime precision and size-only fallback despite older source')

            # Run direct ObjectStore contract cases against this same independent server.
            test_env=dict(env,WEBDAV_TEST_URL=endpoint,CARGO_TARGET_DIR=env.get('CARGO_TARGET_DIR',str(Path('../../work/rustclone-target').resolve())))
            result=subprocess.run(['cargo','test','--test','webdav','--','--ignored'],env=test_env,capture_output=True,text=True,timeout=120)
            assert result.returncode==0,(result.stdout,result.stderr)
            passed.append('ObjectStore multipart out-of-order completion, abort, create-only publication and read preconditions')

            # Independent worker processes must use the same native adapter with no rclone binary.
            with socket.socket() as sock:sock.bind(('127.0.0.1',0));coord_port=sock.getsockname()[1]
            base=f'http://127.0.0.1:{coord_port}'
            coord=subprocess.Popen([binary,'--config',str(config),'serve','--listen',f'127.0.0.1:{coord_port}','--db',str(root/'queue.db')],env=env,stdout=log,stderr=log);processes.append(coord)
            deadline=time.monotonic()+20
            while True:
                try:urllib.request.urlopen(base+'/v1/jobs/missing',timeout=1)
                except urllib.error.HTTPError as e:
                    if e.code==401:break
                except OSError:pass
                assert time.monotonic()<deadline,'coordinator readiness timeout'
                time.sleep(.05)
            job=json.loads(run('submit',src,'dav:distributed','--coordinator',base))['job_id']
            for _ in range(2):
                worker=subprocess.Popen([binary,'--config',str(config),'worker','--coordinator',base,'--transfers','2'],env=env,stdout=log,stderr=log);processes.append(worker)
            status=json.loads(run('status',job,'--wait','--coordinator',base))
            assert status['state']=='succeeded',status
            run('check','--download',src,'dav:distributed')
            passed.append('two worker processes copying to native WebDAV without an upstream binary')
            for p in processes[1:]:
                p.terminate();p.wait(timeout=10)
            processes=processes[:1]
            if args.rclone:
                reference=str(Path(args.rclone).resolve())
                rclone_config=root/'rclone.conf';rclone_config.write_text('[disk]\ntype=local\n')
                native=config.read_text()
                config.write_text(f'rclone_config={json.dumps(str(rclone_config))}\n'+native+f'\n[bridges.legacy]\npath={json.dumps("disk:"+str(root/"legacy"))}\n')
                run('copy','dav:copy-root','legacy:',extra_env={'RUSTCLONE_RCLONE_BIN':reference})
                for key,data in fixtures.items():assert (root/'legacy'/key).read_bytes()==data
                passed.append('optional legacy bridge interoperates with native WebDAV credentials')
        finally:
            for p in reversed(processes):
                if p.poll() is None:
                    p.terminate()
                    try:p.wait(timeout=5)
                    except subprocess.TimeoutExpired:p.kill();p.wait()
            log.close()
    print(json.dumps({'passed':passed,'protocol':'WebDAV over HTTP on loopback with explicit allow_http; real independent WsgiDAV service','native_binary_dependency':'upstream rclone deliberately unavailable during native scenarios',
                      'server_limitation':'WsgiDAV 4.4.1 unquotes Destination before parsing and truncates semicolon MOVE targets; semicolon fixture verifies seeded reads, not publication. A separate Rust HTTP contract verifies publication on a conforming server.'},ensure_ascii=False,indent=2))


if __name__=='__main__':main()
