#!/usr/bin/env python3
"""Exercise native Rust SSH/SFTP against an independent Paramiko server."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import posixpath
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request


def server(args):
    import paramiko
    from paramiko.sftp import CMD_INIT, CMD_VERSION, _VERSION
    from paramiko.message import Message
    root=Path(args.server_root).resolve()
    host=paramiko.Ed25519Key.from_private_key_file(args.host_key)
    public=paramiko.Ed25519Key.from_private_key_file(args.client_key,password='fixture-key-pass').asbytes()
    class Authentication(paramiko.ServerInterface):
        def get_allowed_auths(self,username): return 'publickey,password'
        def check_auth_password(self,user,password):
            with open(root/'auth.log','a') as f:f.write('password\n')
            return paramiko.AUTH_SUCCESSFUL if user=='fixture-user' and password=='fixture-password' else paramiko.AUTH_FAILED
        def check_auth_publickey(self,user,key):
            with open(root/'auth.log','a') as f:f.write('publickey\n')
            return paramiko.AUTH_SUCCESSFUL if user=='fixture-user' and key.asbytes()==public else paramiko.AUTH_FAILED
        def check_channel_request(self,kind,channel): return paramiko.OPEN_SUCCEEDED if kind=='session' else paramiko.OPEN_FAILED_ADMINISTRATIVELY_PROHIBITED
    class Handle(paramiko.SFTPHandle):
        def __init__(self,flags,transport): super().__init__(flags);self.transport=transport
        def stat(self):
            try:return paramiko.SFTPAttributes.from_stat(os.fstat(getattr(self,'readfile',None).fileno() if getattr(self,'readfile',None) else self.writefile.fileno()))
            except OSError as e:return paramiko.SFTPServer.convert_errno(e.errno)
        def read(self,offset,length):
            if (root/'truncate-reads').exists() and offset>=32768:return b''
            return super().read(offset,length)
        def write(self,offset,data):
            result=super().write(offset,data)
            fault=root/'drop-next-upload'
            if fault.exists():
                try:fault.unlink()
                except FileNotFoundError:pass
                else:self.transport.close()
            return result
    class Files(paramiko.SFTPServerInterface):
        def __init__(self,service,*a,transport=None,**kw):super().__init__(service,*a,**kw);self.transport=transport
        def canonicalize(self,path):return posixpath.normpath(path if path.startswith('/') else '/home/'+path)
        def path(self,path):return root/self.canonicalize(path).lstrip('/')
        def call(self,fn,*a):
            try:fn(*a);return paramiko.SFTP_OK
            except OSError as e:return paramiko.SFTPServer.convert_errno(e.errno)
        def list_folder(self,path):
            try:
                result=[]
                for item in self.path(path).iterdir():
                    attrs=paramiko.SFTPAttributes.from_stat(item.lstat());attrs.filename=item.name;result.append(attrs)
                return result
            except OSError as e:return paramiko.SFTPServer.convert_errno(e.errno)
        def stat(self,path):
            try:return paramiko.SFTPAttributes.from_stat(self.path(path).stat())
            except OSError as e:return paramiko.SFTPServer.convert_errno(e.errno)
        def lstat(self,path):
            try:return paramiko.SFTPAttributes.from_stat(self.path(path).lstat())
            except OSError as e:return paramiko.SFTPServer.convert_errno(e.errno)
        def open(self,path,flags,attrs):
            try:
                fd=os.open(self.path(path),flags,attrs.st_mode if attrs.st_mode is not None else 0o666)
                handle=Handle(flags,self.transport)
                if flags&os.O_RDWR:handle.readfile=handle.writefile=os.fdopen(fd,'r+b')
                elif flags&os.O_WRONLY:handle.writefile=os.fdopen(fd,'wb')
                else:handle.readfile=os.fdopen(fd,'rb')
                return handle
            except OSError as e:return paramiko.SFTPServer.convert_errno(e.errno)
        def remove(self,path):return self.call(os.remove,self.path(path))
        def mkdir(self,path,attrs):return self.call(os.mkdir,self.path(path),attrs.st_mode if attrs.st_mode is not None else 0o777)
        def rmdir(self,path):return self.call(os.rmdir,self.path(path))
        def rename(self,old,new):
            if self.path(new).exists():return paramiko.SFTP_FAILURE
            return self.call(os.rename,self.path(old),self.path(new))
        def posix_rename(self,old,new):return self.call(os.replace,self.path(old),self.path(new))
        def chattr(self,path,attrs):return self.call(paramiko.SFTPServer.set_file_attr,str(self.path(path)),attrs)
    class Protocol(paramiko.SFTPServer):
        def _send_server_version(self):
            kind,data=self._read_packet()
            if kind!=CMD_INIT:raise ValueError('invalid init')
            msg=Message();msg.add_int(_VERSION)
            if not args.no_posix_rename:msg.add_string('posix-rename@openssh.com');msg.add_string('1')
            self._send_packet(CMD_VERSION,msg)
            return int.from_bytes(data[:4],'big')
    def connection(client):
        transport=paramiko.Transport(client);transport.add_server_key(host)
        transport.set_subsystem_handler('sftp',Protocol,Files,transport=transport)
        try:
            transport.start_server(server=Authentication())
            while transport.is_active():time.sleep(.03)
        except (EOFError,OSError,paramiko.SSHException):pass
        finally:transport.close()
    sock=socket.socket();sock.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1);sock.bind(('127.0.0.1',args.port));sock.listen(64)
    while True:
        client,_=sock.accept();threading.Thread(target=connection,args=(client,),daemon=True).start()


def free_port():
    with socket.socket() as s:s.bind(('127.0.0.1',0));return s.getsockname()[1]


def main():
    parser=argparse.ArgumentParser();parser.add_argument('--binary',default='target/debug/rustclone');parser.add_argument('--rclone')
    parser.add_argument('--server-root');parser.add_argument('--port',type=int);parser.add_argument('--host-key');parser.add_argument('--client-key');parser.add_argument('--no-posix-rename',action='store_true')
    args=parser.parse_args()
    if args.server_root:return server(args)
    binary=str(Path(args.binary).resolve());reference=str(Path(args.rclone).resolve()) if args.rclone else None;passed=[];processes=[]
    with tempfile.TemporaryDirectory(prefix='native-sftp-') as temporary:
        root=Path(temporary);remote=root/'server';(remote/'home').mkdir(parents=True)
        env={k:v for k,v in os.environ.items() if not k.startswith('RCLONE_')}
        env.update(SFTP_USER='fixture-user',SFTP_PASS='fixture-password',SFTP_KEY_PASS='fixture-key-pass',RUSTCLONE_RCLONE_BIN=str(root/'must-not-run-rclone'),RUSTCLONE_CLUSTER_TOKEN='sftp-cluster-fixture-token')
        for name,phrase in [('host',''),('wrong',''),('client','fixture-key-pass')]:
            subprocess.run(['ssh-keygen','-q','-t','ed25519','-N',phrase,'-f',str(root/name)],check=True,capture_output=True)
        port=free_port();log=(root/'server.log').open('w')
        process=subprocess.Popen([sys.executable,__file__,'--server-root',str(remote),'--port',str(port),'--host-key',str(root/'host'),'--client-key',str(root/'client')],env=env,stdout=log,stderr=log);processes.append(process)
        try:
            deadline=time.monotonic()+20
            while True:
                try:
                    with socket.create_connection(('127.0.0.1',port),timeout=.2):break
                except OSError:
                    assert process.poll() is None,(root/'server.log').read_text()
                    assert time.monotonic()<deadline,'SSH server timeout';time.sleep(.05)
            host_key=' '.join((root/'host.pub').read_text().split()[:2]);wrong_key=' '.join((root/'wrong.pub').read_text().split()[:2])
            known=root/'known_hosts';known.write_text(f'[127.0.0.1]:{port} {host_key}\n')
            config=root/'native.toml'
            base=f'[services.ssh]\nkind="sftp"\nendpoint="sftp://127.0.0.1:{port}"\nusername_env="SFTP_USER"\npassword_env="SFTP_PASS"\nknown_hosts_file={json.dumps(str(known))}\nhome_relative=true\n'
            config.write_text(base)
            def run(*argv,ok=True,selected=config,extra_env=None):
                result=subprocess.run([binary,'--config',str(selected),*map(str,argv)],env=env if extra_env is None else dict(env,**extra_env),capture_output=True,timeout=180)
                assert (result.returncode==0)==ok,(argv,result.returncode,result.stderr.decode(errors='replace'))
                return result.stdout
            source=root/'source';(source/' folder ').mkdir(parents=True)
            fixtures={'zero':b'',' raw [1] %2F & #;.txt ':b'raw UTF-8 name',' folder /中文 文件':b'hello\0world','large.bin':bytes(range(251))*45000}
            for key,data in fixtures.items():(source/key).write_bytes(data)
            run('copy',source,'ssh:dry-run','--dry-run');assert not (remote/'home/dry-run').exists()
            run('copy','ssh:missing-source/',root/'absent',ok=False);assert not (remote/'home/missing-source').exists()
            passed.append('dry-run and missing source scans never create remote directories')
            run('copy',source,'ssh:data','--transfers','2');run('check', '--download',source,'ssh:data')
            for key,data in fixtures.items():assert (remote/'home/data'/key).read_bytes()==data
            run('copy','ssh:data/',root/'roundtrip');run('check', '--download',source,root/'roundtrip')
            passed.append('password-authenticated recursive copy and roundtrip preserve zero bytes, unicode, reserved names, whitespace and large files')
            run('copyto',source/'zero','ssh:data/large.bin');assert (remote/'home/data/large.bin').read_bytes()==b''
            run('copyto',source/'large.bin','ssh:data/large.bin');run('check', '--download',source,'ssh:data')
            run('copyto',source/'zero','ssh:/absolute/deep/renamed.bin');assert (remote/'absolute/deep/renamed.bin').read_bytes()==b''
            assert run('cat','ssh:data/large.bin','--offset','-6','--count','3')==fixtures['large.bin'][-6:-3]
            values=json.loads(run('lsjson','ssh:data/','--recursive','--files-only'));assert {v['Path'] for v in values}==set(fixtures)
            (remote/'home/data/empty/deep').mkdir(parents=True)
            assert {v['Path'] for v in json.loads(run('lsjson','ssh:data/','--recursive','--dirs-only'))}=={' folder ','empty','empty/deep'}
            assert json.loads(run('size','ssh:data','--json'))['bytes']==sum(map(len,fixtures.values()))
            passed.append('POSIX atomic replacement truncates existing files; absolute targets, rename, ranges and empty directories work')
            run('copyto',source/' raw [1] %2F & #;.txt ','ssh:move-source/raw %2F ')
            run('moveto','ssh:move-source/raw %2F ','ssh:move-target/new name ')
            assert not (remote/'home/move-source/raw %2F ').exists()
            assert (remote/'home/move-target/new name ').read_bytes()==fixtures[' raw [1] %2F & #;.txt ']
            passed.append('native SFTP moveto keeps verified content and removes the canonical source path')
            run('copy','ssh:data','ssh:/home/data/sub','--dry-run',ok=False)
            assert not (remote/'home/data/sub').exists()
            passed.append('home-relative and absolute aliases resolve to the same physical overlap scope')
            (remote/'home/data/extra').write_bytes(b'preserve until source verified')
            run('sync','ssh:missing-source/','ssh:data',ok=False);assert (remote/'home/data/extra').exists()
            run('sync',source,'ssh:data');assert not (remote/'home/data/extra').exists()
            passed.append('sync delete-after and missing-source deletion barrier')
            auth=root/'server/auth.log';before=auth.read_bytes()
            rejected=root/'wrong.toml';rejected.write_text(base.replace(str(known),str(root/'wrong_hosts')))
            (root/'wrong_hosts').write_text(f'[127.0.0.1]:{port} {wrong_key}\n')
            run('ls','ssh:data/',selected=rejected,ok=False);assert auth.read_bytes()==before
            run('ls','ssh:data/',extra_env={'SFTP_PASS':'wrong-password'},ok=False)
            passed.append('untrusted server key is rejected before authentication; wrong credentials fail')
            hashed=root/'hashed_hosts';hashed.write_bytes(known.read_bytes());subprocess.run(['ssh-keygen','-H','-f',str(hashed)],check=True,capture_output=True)
            hashed_config=root/'hashed.toml';hashed_config.write_text(base.replace(str(known),str(hashed)));run('ls','ssh:data/',selected=hashed_config)
            pinned=root/'pinned.toml';pinned.write_text(base.replace(f'known_hosts_file={json.dumps(str(known))}',f'host_keys=[{json.dumps(host_key)}]'));run('ls','ssh:data/',selected=pinned)
            passed.append('hashed known_hosts and explicitly pinned host_keys authenticate the expected server')
            keyconfig=root/'key.toml';keyconfig.write_text(base.replace('password_env="SFTP_PASS"',f'private_key_file={json.dumps(str(root/"client"))}\nkey_passphrase_env="SFTP_KEY_PASS"'))
            run('copyto',source/'zero','ssh:key-auth/zero',selected=keyconfig);run('ls','ssh:key-auth/',selected=keyconfig)
            run('ls','ssh:data/',selected=keyconfig,extra_env={'SFTP_KEY_PASS':'wrong-passphrase'},ok=False)
            pemconfig=root/'pem.toml';pemconfig.write_text(keyconfig.read_text().replace(f'private_key_file={json.dumps(str(root/"client"))}','private_key_env="SFTP_PEM"'))
            run('ls','ssh:data/',selected=pemconfig,extra_env={'SFTP_PEM':(root/'client').read_text()})
            passed.append('encrypted private-key file and in-memory private key authenticate; wrong passphrase is rejected')
            (remote/'home/data/link').symlink_to(remote/'home/key-auth/zero')
            run('copy','ssh:data/',root/'symlink-result',ok=False);run('cat','ssh:data/link',ok=False)
            (remote/'home/data/link').unlink()
            passed.append('SFTP symlinks are rejected during listing and explicit reads')
            old_target=root/'truncated-result';old_target.write_bytes(b'keep old target')
            (remote/'truncate-reads').touch()
            try:run('copyto','ssh:data/large.bin',old_target,ok=False)
            finally:(remote/'truncate-reads').unlink()
            assert old_target.read_bytes()==b'keep old target'
            passed.append('premature remote EOF fails the copy and preserves the existing local target')
            # ObjectStore contract against this independent service.
            contract_env=dict(env,SFTP_TEST_URL=f'sftp://127.0.0.1:{port}/contract',SFTP_TEST_KNOWN_HOSTS=str(known))
            result=subprocess.run(['cargo','test','--locked','--test','sftp','--','--ignored'],env=contract_env,capture_output=True,text=True,timeout=180)
            assert result.returncode==0,(result.stdout,result.stderr)
            passed.append('ObjectStore multipart order, cancellation, conditional rejection, truncation and idempotent deletion')
            # A server without POSIX rename may publish new names, but must not
            # delete an old target to work around its refusal to overwrite.
            legacy_port=free_port()
            legacy_server=subprocess.Popen([sys.executable,__file__,'--server-root',str(remote),'--port',str(legacy_port),'--host-key',str(root/'host'),'--client-key',str(root/'client'),'--no-posix-rename'],env=env,stdout=log,stderr=log);processes.append(legacy_server)
            deadline=time.monotonic()+20
            while True:
                try:
                    with socket.create_connection(('127.0.0.1',legacy_port),timeout=.2):break
                except OSError:
                    assert legacy_server.poll() is None and time.monotonic()<deadline,'legacy SFTP readiness';time.sleep(.05)
            legacy_config=root/'no-posix.toml';legacy_config.write_text(pinned.read_text().replace(f':{port}',f':{legacy_port}'))
            run('copyto',source/'zero','ssh:no-posix/old',selected=legacy_config)
            run('copyto',source/'large.bin','ssh:no-posix/old',selected=legacy_config,ok=False)
            assert (remote/'home/no-posix/old').read_bytes()==b''
            assert not list((remote/'home/no-posix').glob('.rustclone-upload-*.partial'))
            passed.append('standard SFTP rename fallback publishes new names and preserves existing targets when overwrite is refused')
            if reference:
                obscured=subprocess.check_output([reference,'obscure','fixture-password'],env=env,text=True).strip()
                ini=root/'rclone.conf';ini.write_text(f'[ssh]\ntype=sftp\nhost=127.0.0.1\nport={port}\nuser=fixture-user\npass={obscured}\nknown_hosts_file={known}\ndisable_hashcheck=true\nshell_type=none\nencoding=None\n[shortcut]\ntype=alias\nremote=ssh:data\n')
                for command in ['copyto','moveto']:
                    for same_time in [False,True]:
                        results=[]
                        for executable,label in [(binary,'rust'),(reference,'go')]:
                            local=root/f'default-{command}-{same_time}-{label}';local.write_bytes(b'good');os.utime(local,(1700000100,)*2)
                            target=remote/'home'/local.name;target.write_bytes(b'evil');os.utime(target,((1700000100 if same_time else 1700000000),)*2)
                            p=subprocess.run([executable,'--config',str(ini),command,str(local),'ssh:'+local.name],env=env,capture_output=True,timeout=120);assert p.returncode==0,p.stderr
                            results.append((local.exists(),target.read_bytes(),target.stat().st_mtime_ns))
                        assert results[0]==results[1],(command,same_time,results)
                        passed.append(f'SFTP default {command} same_time={same_time}: upstream data/source retention/mtime parity without shell hashes')
                for remote_path in ('ssh:data/','ssh:/home/data/','shortcut:'):
                    expected=subprocess.check_output([reference,'--config',str(ini),'ls',remote_path],env=env)
                    assert sorted(run('ls',remote_path,selected=ini).splitlines())==sorted(expected.splitlines())
                run('copyto',source/'zero','ssh:ini-auth/deep/zero',selected=ini)
                assert (remote/'home/ini-auth/deep/zero').read_bytes()==b''
                passed.append('native INI password, alias, home/absolute paths and listing match pinned upstream Rclone')
                key_pass=subprocess.check_output([reference,'obscure','fixture-key-pass'],env=env,text=True).strip()
                ini_key=root/'key-pem.conf';ini_key.write_text(ini.read_text().replace(f'pass = {obscured}',f'key_pem = {json.dumps((root/"client").read_text())[1:-1]}\nkey_file_pass = {key_pass}').replace(f'pass={obscured}',f'key_pem={json.dumps((root/"client").read_text())[1:-1]}\nkey_file_pass={key_pass}'))
                expected=subprocess.check_output([reference,'--config',str(ini_key),'ls','ssh:data/'],env=env)
                assert sorted(run('ls','ssh:data/',selected=ini_key).splitlines())==sorted(expected.splitlines())
                passed.append('escaped INI key_pem and obscured key passphrase authenticate identically to upstream')
            # Persist canonical paths, restart coordinator, then run two workers.
            coord_port=free_port();base_url=f'http://127.0.0.1:{coord_port}'
            def coordinator():
                p=subprocess.Popen([binary,'--config',str(config),'serve','--listen',f'127.0.0.1:{coord_port}','--db',str(root/'queue.db'),'--lease-seconds','2'],env=env,stdout=log,stderr=log);processes.append(p)
                deadline=time.monotonic()+20
                while True:
                    try:urllib.request.urlopen(base_url+'/v1/jobs/missing',timeout=.3)
                    except urllib.error.HTTPError as e:
                        if e.code==401:return p
                    except OSError:pass
                    assert p.poll() is None and time.monotonic()<deadline,'coordinator readiness';time.sleep(.05)
            coord=coordinator();job=json.loads(run('submit',source,'ssh:distributed','--coordinator',base_url))['job_id']
            run('submit',source,'ssh:/home/distributed/sub','--coordinator',base_url,ok=False)
            coord.terminate();coord.wait(timeout=10);coord=coordinator()
            (remote/'drop-next-upload').touch()
            for _ in range(2):processes.append(subprocess.Popen([binary,'--config',str(config),'worker','--coordinator',base_url,'--transfers','2'],env=env,stdout=log,stderr=log))
            status=json.loads(run('status',job,'--wait','--coordinator',base_url));assert status['state']=='succeeded',status
            run('check', '--download',source,'ssh:distributed')
            with sqlite3.connect(root/'queue.db') as db:
                rows='\n'.join(str(row) for row in db.execute('SELECT * FROM jobs'))+'\n'+'\n'.join(str(row) for row in db.execute('SELECT * FROM tasks'))
                assert '@sftp-path/' in rows and 'home/distributed' in rows
                assert 'fixture-password' not in rows and 'fixture-key-pass' not in rows
                assert db.execute('SELECT MAX(attempts) FROM tasks').fetchone()[0]>1
            assert not (remote/'drop-next-upload').exists()
            assert not list((remote/'home/distributed').rglob('.rustclone-upload-*.partial'))
            passed.append('durable absolute paths, reservation aliases, coordinator restart, two workers and SSH disconnect recovery')
            for p in processes[1:]:
                if p.poll() is None:p.terminate();p.wait(timeout=10)
            processes=processes[:1]
            if reference:
                legacy=root/'legacy.conf';legacy.write_text('[disk]\ntype=local\n')
                mixed=root/'mixed.toml';mixed.write_text(f'rclone_config={json.dumps(str(legacy))}\n'+config.read_text()+f'\n[bridges.legacy]\npath={json.dumps("disk:"+str(root/"bridge-result"))}\n')
                run('copy','ssh:data/','legacy:',selected=mixed,extra_env={'RUSTCLONE_RCLONE_BIN':reference})
                for key,data in fixtures.items():assert (root/'bridge-result'/key).read_bytes()==data
                passed.append('optional upstream bridge interoperates with native SSH credentials and absolute durable paths')
        finally:
            for p in reversed(processes):
                if p.poll() is None:
                    p.terminate()
                    try:p.wait(timeout=5)
                    except subprocess.TimeoutExpired:p.kill();p.wait()
            log.close()
    print(json.dumps({'passed':passed,'protocol':'SSH with SFTP v3 against independent Paramiko; host-key verification enabled','native_binary_dependency':'upstream rclone unavailable for native scenarios','scope':'password and Ed25519 encrypted key authentication; known_hosts and pinned host keys; no shell commands, SSH agent, proxy, certificate authority or exhaustive vendor coverage'},ensure_ascii=False,indent=2))


if __name__=='__main__':main()
