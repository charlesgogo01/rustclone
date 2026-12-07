#!/usr/bin/env python3
"""Native Rclone INI compatibility against independent services and upstream encryption."""
import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
import unicodedata
import urllib.error
import urllib.request


def port():
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--binary', default='target/debug/rustclone')
    parser.add_argument('--rclone', required=True)
    args = parser.parse_args()
    native, reference = str(Path(args.binary).resolve()), str(Path(args.rclone).resolve())
    passed = []
    processes = []
    with tempfile.TemporaryDirectory(prefix='ini-parity-') as temporary:
        root = Path(temporary)
        env = {key: value for key, value in os.environ.items() if not key.startswith('RCLONE_')}
        env.update(RUSTCLONE_RCLONE_BIN=str(root/'must-not-run-rclone'),
                   RUSTCLONE_CLUSTER_TOKEN='ini-fixture-cluster-token',
                   AWS_ACCESS_KEY_ID='ini-ak-fixture', AWS_SECRET_ACCESS_KEY='ini-sk-fixture',
                   AWS_DEFAULT_REGION='us-east-1', DAV_USER='fixture-user', DAV_PASS='ini-secret-pass',
                   FTP_USER='fixture-user', FTP_PASS='ini-secret-pass')
        log = (root/'services.log').open('w')
        try:
            s3_port, dav_port, ftp_port = port(), port(), port()
            dav_root, ftp_root = root/'dav', root/'ftp'
            dav_root.mkdir(); ftp_root.mkdir()
            for argv in [[sys.executable, '-m', 'moto.server', '-H', '127.0.0.1', '-p', str(s3_port)],
                         [sys.executable, 'scripts/webdav_e2e.py', '--server-root', str(dav_root), '--port', str(dav_port)],
                         [sys.executable, 'scripts/ftp_e2e.py', '--server-root', str(ftp_root), '--port', str(ftp_port)]]:
                processes.append(subprocess.Popen(argv, env=env, stdout=log, stderr=log))
            deadline = time.monotonic()+20
            for value in (s3_port, dav_port, ftp_port):
                while True:
                    try:
                        with socket.create_connection(('127.0.0.1',value),timeout=.2): break
                    except OSError:
                        assert time.monotonic()<deadline, 'fixture readiness timeout'
                        time.sleep(.05)
            import boto3
            s3=boto3.client('s3',endpoint_url=f'http://127.0.0.1:{s3_port}',region_name='us-east-1',
                            aws_access_key_id=env['AWS_ACCESS_KEY_ID'],aws_secret_access_key=env['AWS_SECRET_ACCESS_KEY'])
            for bucket in ('ini-one','ini-two'): s3.create_bucket(Bucket=bucket)
            obscured=subprocess.check_output([reference,'obscure',env['DAV_PASS']],env=env,text=True).strip()
            source=root/'source';(source/'目录').mkdir(parents=True)
            content={'a.txt':b'hello','zero':b'','name [1] %2F ':b'raw','目录/文 件':b'unicode',
                     'large.bin':bytes(range(251))*45000}
            for key,data in content.items(): (source/key).write_bytes(data)
            config=root/'rclone.conf'
            config.write_text(f'''# Standard Rclone INI, not Rust TOML.
[disk]
type = local
[source]
type = alias
remote = disk:{source}
[cloud]
type = s3
provider = Other
endpoint = http://127.0.0.1:{s3_port}
region = us-east-1
access_key_id = {env['AWS_ACCESS_KEY_ID']}
secret_access_key = {env['AWS_SECRET_ACCESS_KEY']}
force_path_style = true
no_check_bucket = true
[cloud-alias]
type = alias
remote = cloud:ini-one/data
[job-alias]
type = alias
remote = cloud:ini-one/jobs
[dav]
type = webdav
url = http://127.0.0.1:{dav_port}/dav
vendor = other
user = {env['DAV_USER']}
pass = {obscured}
[ftp]
type = ftp
host = 127.0.0.1
port = {ftp_port}
user = {env['FTP_USER']}
pass = {obscured}
encoding = None
[legacy]
type = memory
''')
            config.chmod(0o600)
            def run(binary,*argv,ok=True,config_path=config,extra_env=None):
                selected=env if extra_env is None else dict(env,**extra_env)
                result=subprocess.run([binary,'--config',str(config_path),*map(str,argv)],env=selected,
                                      capture_output=True,timeout=120)
                assert (result.returncode==0)==ok,(argv,result.returncode,result.stderr.decode(errors='replace'))
                return result.stdout
            expected=run(reference,'listremotes')
            assert run(native,'listremotes')==expected,(run(native,'listremotes'),expected)
            assert sorted(run(native,'ls','source:').splitlines())==sorted(run(reference,'ls','source:').splitlines())
            run(native,'copyto','disk:'+str(source/'a.txt'),'disk:'+str(root/'renamed.txt'))
            assert (root/'renamed.txt').read_bytes()==content['a.txt']
            passed.append('native INI listremotes, local remote, nested alias, and exact-file rename match upstream')
            run(native,'copy','source:','cloud:ini-one/data')
            run(native,'check','source:','cloud-alias:')
            run(native,'copy','cloud-alias:','cloud:ini-two/data')
            run(native,'check','cloud:ini-one/data','cloud:ini-two/data')
            run(native,'copyto','cloud:ini-two/data/a.txt','cloud:ini-one/renamed/x.txt')
            assert s3.get_object(Bucket='ini-one',Key='renamed/x.txt')['Body'].read()==content['a.txt']
            run(native,'copyto',source/'a.txt','cloud:ini-two',ok=False)
            run(native,'copy',source/'a.txt','cloud:ini-two')
            assert s3.get_object(Bucket='ini-two',Key='a.txt')['Body'].read()==content['a.txt']
            run(native,'copy','cloud:ini-two/data/',root/'s3-roundtrip')
            run(native,'check','source:',root/'s3-roundtrip')
            passed.append('one S3 INI profile spans multiple buckets, aliases, root copies and exact-object renames')
            for remote in ('cloud:ini-one/data/','cloud:ini-two/data/'):
                assert sorted(run(native,'ls',remote).splitlines())==sorted(run(reference,'ls',remote).splitlines())
            run(native,'copy','source:','disk:'+str(source/'sub'),'--dry-run',ok=False)
            run(native,'copy','cloud-alias:','cloud:ini-one/data/sub','--dry-run',ok=False)
            passed.append('S3 listing matches upstream and aliases cannot bypass source/destination overlap checks')
            for remote in ('dav','ftp'):
                run(native,'copy','source:',remote+':data')
                run(native,'check','source:',remote+':data')
                assert sorted(run(native,'ls',remote+':data/').splitlines())==sorted(run(reference,'ls',remote+':data/').splitlines())
                backing=dav_root if remote=='dav' else ftp_root
                for key,data in content.items():assert (backing/'data'/key).read_bytes()==data
                passed.append(remote+': obscured INI password authenticates native reads and writes; listing matches upstream')
            override={'RCLONE_CONFIG_DAV_USER':env['DAV_USER'],'RCLONE_CONFIG_DAV_PASS':obscured}
            wrong=root/'wrong-user.conf';wrong.write_text(config.read_text().replace('user = fixture-user','user = wrong-user'))
            for binary in (native,reference):run(binary,'ls','dav:data/',config_path=wrong,extra_env=override)
            passed.append('remote-specific environment overrides take precedence over INI values')
            both=dict(override,RCLONE_WEBDAV_USER=env['DAV_USER'])
            for binary in (native,reference):run(binary,'ls','dav:data/',config_path=wrong,extra_env=both)
            conflict=dict(override,RCLONE_WEBDAV_USER='wrong-global-user')
            outcomes=[]
            for binary in (reference,native):
                result=subprocess.run([binary,'--config',str(config),'ls','dav:data/'],env=dict(env,**conflict),capture_output=True,timeout=30)
                outcomes.append(result.returncode==0)
            assert outcomes[0]==outcomes[1],('backend versus per-remote environment precedence',outcomes)
            for binary in (native,reference):
                run(binary,'ls','dav:data/',config_path=wrong,extra_env=dict(override,RCLONE_WEBDAV_USER=''))
            passed.append('backend and remote-specific environment precedence matches pinned upstream')
            # Check encrypted input generated by the actual upstream, not by the Rust decoder.
            encrypted=root/'encrypted.conf';shutil.copy2(config,encrypted)
            master='Ｆｉｘｔｕｒｅ密码'
            helper=root/'password.py';helper.write_text('import os\nprint(os.environ["INI_FIXTURE_MASTER"])\n')
            result=subprocess.run([reference,'--config',str(encrypted),'--password-command',f'{sys.executable} {helper}',
                                   'config','encryption','set'],env=dict(env,INI_FIXTURE_MASTER=master),
                                  capture_output=True,timeout=30)
            assert result.returncode==0,result.stderr
            assert 'RCLONE_ENCRYPT_V0:' in encrypted.read_text()
            original=encrypted.read_bytes()
            password_env={'RCLONE_CONFIG_PASS':unicodedata.normalize('NFKC',master)}
            assert run(native,'listremotes',config_path=encrypted,extra_env=password_env)==run(reference,'listremotes',config_path=encrypted,extra_env=password_env)
            run(native,'check','source:','cloud:ini-one/data',config_path=encrypted,extra_env=password_env)
            run(native,'listremotes',config_path=encrypted,extra_env={'RCLONE_CONFIG_PASS':'wrong-password'},ok=False)
            text=encrypted.read_text();marker,body=text.split('RCLONE_ENCRYPT_V0:',1)
            box=bytearray(base64.b64decode(body));box[40]^=1
            damaged=root/'damaged.conf';damaged.write_text(marker+'RCLONE_ENCRYPT_V0:\n'+base64.b64encode(box).decode())
            run(native,'listremotes',config_path=damaged,extra_env=password_env,ok=False)
            assert encrypted.read_bytes()==original
            passed.append('upstream-generated encrypted configuration, NFKC password, authentication failure and immutable input')
            bad=root/'bad.conf';bad.write_text(config.read_text().replace('no_check_bucket = true','server_side_encryption = aws:kms'))
            run(native,'copy','source:','cloud:ini-one/must-not-write',config_path=bad,ok=False)
            assert not s3.list_objects_v2(Bucket='ini-one',Prefix='must-not-write/').get('Contents')
            cycle=root/'cycle.conf';cycle.write_text('[a]\ntype=alias\nremote=b:\n[b]\ntype=alias\nremote=a:\n')
            run(native,'ls','a:',config_path=cycle,ok=False)
            malformed=root/'malformed.conf';malformed.write_text('[secret]\nSECRET_FIXTURE_WITHOUT_ASSIGNMENT\n')
            failure=subprocess.run([native,'--config',str(malformed),'listremotes'],env=env,capture_output=True,timeout=10)
            assert failure.returncode!=0 and b'SECRET_FIXTURE_WITHOUT_ASSIGNMENT' not in failure.stderr
            passed.append('unsupported security options, alias cycles and malformed files fail closed without echoing secret data')
            for binary in (native,reference):
                result=subprocess.run([binary,'listremotes'],env=dict(env,RCLONE_CONFIG=str(config)),capture_output=True,timeout=10)
                assert result.returncode==0 and result.stdout==expected,result.stderr
                assert run(binary,'listremotes',config_path='',extra_env={'RCLONE_CONFIG':str(config)})==b''
            passed.append('RCLONE_CONFIG path and an explicit empty configuration match upstream')

            coord_port=port();base=f'http://127.0.0.1:{coord_port}';db=root/'queue.db'
            def coordinator():
                p=subprocess.Popen([native,'--config',str(config),'serve','--listen',base[7:],'--db',str(db)],env=env,stdout=log,stderr=log)
                processes.append(p)
                deadline=time.monotonic()+15
                while True:
                    try:urllib.request.urlopen(base+'/v1/capabilities',timeout=1)
                    except urllib.error.HTTPError as error:
                        if error.code==401:return p
                    except OSError:pass
                    assert p.poll() is None and time.monotonic()<deadline
                    time.sleep(.05)
            coord=coordinator()
            jobs=[json.loads(run(native,'submit','source:',f'cloud:{bucket}/jobs','--coordinator',base))['job_id'] for bucket in ('ini-one','ini-two')]
            run(native,'submit','source:','job-alias:','--coordinator',base,ok=False)
            coord.terminate();coord.wait(timeout=10);processes.remove(coord)
            config.write_text(config.read_text().replace(env['AWS_SECRET_ACCESS_KEY'],'rotated-ini-sk-fixture'))
            coordinator()
            for _ in range(2):
                processes.append(subprocess.Popen([native,'--config',str(config),'worker','--coordinator',base,'--transfers','2'],env=env,stdout=log,stderr=log))
            for job in jobs:assert json.loads(run(native,'status',job,'--wait','--coordinator',base))['state']=='succeeded'
            for bucket in ('ini-one','ini-two'):run(native,'check','source:',f'cloud:{bucket}/jobs')
            with sqlite3.connect(db) as connection:
                assert connection.execute('select count(*) from jobs').fetchone()[0]==2
                encoded=''.join(row[0] for row in connection.execute('select plan from jobs'))+''.join(row[0] for row in connection.execute('select body from tasks'))
            for secret in [env['AWS_ACCESS_KEY_ID'],env['AWS_SECRET_ACCESS_KEY'],'rotated-ini-sk-fixture',env['DAV_PASS'],obscured,master]:assert secret not in encoded
            passed.append('two workers, two buckets, restart, credential rotation, durable namespace and reservation checks')
            passed.append('job plans and task rows contain neither plaintext nor obscured credentials')
        finally:
            for process in reversed(processes):
                if process.poll() is None:
                    process.terminate()
                    try: process.wait(timeout=5)
                    except subprocess.TimeoutExpired: process.kill();process.wait()
            log.close()
    print(json.dumps({'passed':passed,'reference':'rclone v1.76.0','scope':'native supported INI profiles and credential formats; not all configuration options'},ensure_ascii=False,indent=2))


if __name__=='__main__':main()
