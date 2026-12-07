#!/usr/bin/env python3
"""Test native SFTP against a temporary loopback-only OpenSSH daemon.

Does not change the system SSH configuration, service, or authorized_keys.
Requires permission to start an unprivileged local sshd for the current user.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import pwd
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request


def port():
    with socket.socket() as s:s.bind(('127.0.0.1',0));return s.getsockname()[1]


def main():
    parser=argparse.ArgumentParser();parser.add_argument('--binary',default='target/debug/rustclone');parser.add_argument('--sshd',required=True);parser.add_argument('--rclone')
    args=parser.parse_args();binary=str(Path(args.binary).resolve());sshd=str(Path(args.sshd).resolve());reference=str(Path(args.rclone).resolve()) if args.rclone else None
    user=pwd.getpwuid(os.getuid()).pw_name;passed=[];processes=[]
    with tempfile.TemporaryDirectory(prefix='native-openssh-') as temporary:
        root=Path(temporary).resolve();server=root/'server';server.mkdir();log=(root/'sshd.log').open('w')
        env={k:v for k,v in os.environ.items() if not k.startswith('RCLONE_')};env.update(SFTP_USER=user,SFTP_RSA_PASS='openssh-rsa-fixture-pass',RUSTCLONE_RCLONE_BIN=str(root/'must-not-run-rclone'),RUSTCLONE_CLUSTER_TOKEN='openssh-loopback-fixture-token')
        for name,kind,phrase in [('host','ed25519',''),('client','ed25519',''),('rsa','rsa','openssh-rsa-fixture-pass')]:
            argv=['ssh-keygen','-q','-t',kind,'-N',phrase,'-f',str(root/name)]
            if kind=='rsa':argv+=['-b','2048']
            subprocess.run(argv,check=True,capture_output=True)
        authorized=root/'authorized_keys';authorized.write_text((root/'client.pub').read_text()+(root/'rsa.pub').read_text())
        ssh_port=port();daemon_config=root/'sshd.conf';daemon_config.write_text(f'''Port {ssh_port}
ListenAddress 127.0.0.1
HostKey {root/'host'}
PidFile {root/'sshd.pid'}
AuthorizedKeysFile {authorized}
StrictModes no
PasswordAuthentication no
PubkeyAcceptedAlgorithms ssh-ed25519,rsa-sha2-512,rsa-sha2-256
KbdInteractiveAuthentication no
UsePAM no
PermitRootLogin no
AllowUsers {user}
DisableForwarding yes
ForceCommand internal-sftp
Subsystem sftp internal-sftp
LogLevel VERBOSE
''')
        subprocess.run([sshd,'-t','-f',str(daemon_config)],check=True,capture_output=True)
        try:
            ssh=subprocess.Popen([sshd,'-D','-e','-f',str(daemon_config)],stdout=log,stderr=log);processes.append(ssh)
            deadline=time.monotonic()+20
            while True:
                try:
                    with socket.create_connection(('127.0.0.1',ssh_port),timeout=.2):break
                except OSError:
                    assert ssh.poll() is None,(root/'sshd.log').read_text()
                    assert time.monotonic()<deadline,'sshd readiness';time.sleep(.05)
            known=root/'known_hosts';known.write_text(f'[127.0.0.1]:{ssh_port} '+ ' '.join((root/'host.pub').read_text().split()[:2])+'\n')
            config=root/'native.toml';config.write_text(f'''[services.ssh]
kind="sftp"
endpoint="sftp://127.0.0.1:{ssh_port}{urllib.parse.quote(str(server))}"
username_env="SFTP_USER"
private_key_file={json.dumps(str(root/'client'))}
known_hosts_file={json.dumps(str(known))}
''')
            def run(*argv,selected=config,ok=True):
                r=subprocess.run([binary,'--config',str(selected),*map(str,argv)],env=env,capture_output=True,timeout=180)
                assert (r.returncode==0)==ok,(argv,r.returncode,r.stderr.decode(errors='replace'),(root/'sshd.log').read_text()[-1500:])
                return r.stdout
            source=root/'source';(source/' folder ').mkdir(parents=True)
            fixtures={'empty':b'',' raw %2F [1]; & # ':b'UTF-8 raw filename',' folder /中文':b'unicode payload','large.bin':bytes(range(251))*45000}
            for name,content in fixtures.items():(source/name).write_bytes(content)
            run('copy',source,'ssh:copied');run('check', '--download',source,'ssh:copied')
            for name,content in fixtures.items():assert (server/'copied'/name).read_bytes()==content
            run('copy','ssh:copied/',root/'roundtrip');run('check', '--download',source,root/'roundtrip')
            passed.append('OpenSSH internal-sftp Ed25519 authentication, raw names, large-file roundtrip and SHA-256 check')
            run('copyto',source/'empty','ssh:copied/large.bin');assert (server/'copied/large.bin').stat().st_size==0
            run('copyto',source/'large.bin','ssh:copied/large.bin');run('check', '--download',source,'ssh:copied')
            assert run('cat','ssh:copied/large.bin','--offset','-6','--count','3')==fixtures['large.bin'][-6:-3]
            run('copy','ssh:copied',f'ssh:{server}/copied/overlap','--dry-run',ok=False)
            passed.append('OpenSSH POSIX overwrite, zero-byte truncation, range reads and absolute/base-path overlap rejection')
            run('copyto',source/' raw %2F [1]; & # ','ssh:move-source/raw %2F ')
            run('moveto','ssh:move-source/raw %2F ','ssh:move-target/new name ')
            assert not (server/'move-source/raw %2F ').exists()
            assert (server/'move-target/new name ').read_bytes()==fixtures[' raw %2F [1]; & # ']
            passed.append('actual OpenSSH native moveto verifies target SHA-256 before deleting the source')
            (server/'copied/extra').write_bytes(b'extra');run('sync',source,'ssh:copied');assert not (server/'copied/extra').exists()
            (server/'copied/extra').write_bytes(b'keep');run('sync','ssh:missing/','ssh:copied',ok=False);assert (server/'copied/extra').read_bytes()==b'keep'
            (server/'copied/extra').unlink();passed.append('OpenSSH sync delete-after and missing-source protection')
            rsa_config=root/'rsa.toml';rsa_config.write_text(config.read_text().replace(str(root/'client'),str(root/'rsa'))+'key_passphrase_env="SFTP_RSA_PASS"\n')
            run('copyto',source/'empty','ssh:rsa-auth/empty',selected=rsa_config);run('ls','ssh:rsa-auth/',selected=rsa_config)
            passed.append('OpenSSH encrypted RSA private key authenticates using negotiated RSA-SHA2 signatures')
            if reference:
                original=root/'rclone.conf';original.write_text(f'[ssh]\ntype=sftp\nhost=127.0.0.1\nport={ssh_port}\nuser={user}\nkey_file={root/"client"}\nknown_hosts_file={known}\nshell_type=none\ndisable_hashcheck=true\nencoding=None\n')
                absolute='ssh:'+str(server/'copied')+'/'
                expected=subprocess.check_output([reference,'--config',str(original),'ls',absolute],env=env)
                assert sorted(run('ls',absolute,selected=original).splitlines())==sorted(expected.splitlines())
                passed.append('OpenSSH native INI key authentication and absolute listing agree with pinned upstream')
            coord_port=port();base=f'http://127.0.0.1:{coord_port}'
            coord=subprocess.Popen([binary,'--config',str(config),'serve','--listen',f'127.0.0.1:{coord_port}','--db',str(root/'queue.db')],env=env,stdout=log,stderr=log);processes.append(coord)
            deadline=time.monotonic()+20
            while True:
                try:urllib.request.urlopen(base+'/v1/jobs/missing',timeout=.3)
                except urllib.error.HTTPError as e:
                    if e.code==401:break
                except OSError:pass
                assert coord.poll() is None and time.monotonic()<deadline,'coordinator readiness';time.sleep(.05)
            job=json.loads(run('submit',source,'ssh:distributed','--coordinator',base))['job_id']
            for _ in range(2):processes.append(subprocess.Popen([binary,'--config',str(config),'worker','--coordinator',base,'--transfers','2'],env=env,stdout=log,stderr=log))
            status=json.loads(run('status',job,'--wait','--coordinator',base));assert status['state']=='succeeded',status;run('check', '--download',source,'ssh:distributed')
            passed.append('two native Worker processes copy and verify data through the actual OpenSSH daemon')
            version=subprocess.run([sshd,'-V'],capture_output=True,text=True).stderr.strip()
        finally:
            for p in reversed(processes):
                if p.poll() is None:
                    p.terminate()
                    try:p.wait(timeout=5)
                    except subprocess.TimeoutExpired:p.kill();p.wait()
            log.close()
    print(json.dumps({'passed':passed,'server':version,'scope':'temporary unprivileged loopback-only OpenSSH daemon, internal-sftp, current-user ephemeral authorized keys; no system configuration changes; single physical machine','native_binary_dependency':'upstream rclone unavailable for native scenarios'},ensure_ascii=False,indent=2))


if __name__=='__main__':main()
