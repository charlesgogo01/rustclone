#!/usr/bin/env python3
"""Native FTP and explicit FTPS against a separate pyftpdlib process, with no Go dependency."""
import argparse
import datetime
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time


def free_port():
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]


def certificate(root):
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import rsa
    from cryptography.x509.oid import NameOID, ExtendedKeyUsageOID
    ca_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, 'localhost')])
    ca_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, 'Rustclone fixture CA')])
    now = datetime.datetime.now(datetime.timezone.utc)
    ca = (x509.CertificateBuilder().subject_name(ca_name).issuer_name(ca_name)
          .public_key(ca_key.public_key()).serial_number(x509.random_serial_number())
          .not_valid_before(now - datetime.timedelta(minutes=5))
          .not_valid_after(now + datetime.timedelta(days=1))
          .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
          .sign(ca_key, hashes.SHA256()))
    cert = (x509.CertificateBuilder().subject_name(name).issuer_name(ca_name)
            .public_key(key.public_key()).serial_number(x509.random_serial_number())
            .not_valid_before(now - datetime.timedelta(minutes=5))
            .not_valid_after(now + datetime.timedelta(days=1))
            .add_extension(x509.SubjectAlternativeName([x509.DNSName('localhost')]), critical=False)
            .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
            .add_extension(x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH]), critical=False)
            .sign(ca_key, hashes.SHA256()))
    path = root / 'server.pem'
    path.write_bytes(cert.public_bytes(serialization.Encoding.PEM) + key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.TraditionalOpenSSL,
        serialization.NoEncryption()))
    trust = root / 'ca.pem'
    trust.write_bytes(ca.public_bytes(serialization.Encoding.PEM))
    return path, trust


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--binary', default='target/debug/rustclone')
    parser.add_argument('--rclone')
    parser.add_argument('--server-root')
    parser.add_argument('--port', type=int)
    parser.add_argument('--certificate')
    parser.add_argument('--legacy-list', action='store_true')
    args = parser.parse_args()
    if args.server_root:
        from pyftpdlib.authorizers import DummyAuthorizer
        from pyftpdlib.handlers import FTPHandler, TLS_FTPHandler
        from pyftpdlib.servers import FTPServer
        authorizer = DummyAuthorizer()
        authorizer.add_user(os.environ['FTP_USER'], os.environ['FTP_PASS'], args.server_root, perm='elradfmwMT')
        class Handler(TLS_FTPHandler if args.certificate else FTPHandler):
            def ftp_MLST(self, path):
                if args.legacy_list:
                    self.respond('502 MLST unavailable in compatibility fixture.')
                else:
                    super().ftp_MLST(path)

            def ftp_MLSD(self, path):
                if args.legacy_list:
                    self.respond('502 MLSD unavailable in compatibility fixture.')
                else:
                    super().ftp_MLSD(path)
        Handler.authorizer = authorizer
        if args.certificate:
            Handler.certfile = args.certificate
            Handler.tls_control_required = True
            Handler.tls_data_required = True
        server = FTPServer(('127.0.0.1', args.port), Handler)
        server.max_cons = 200
        server.max_cons_per_ip = 200
        server.serve_forever()
        return

    binary = str(Path(args.binary).resolve())
    passed = []
    with tempfile.TemporaryDirectory(prefix='native-ftp-') as temp:
        root = Path(temp)
        cert, trust = certificate(root)
        for secure, legacy_list in ((False, False), (True, False), (False, True)):
            scheme = 'ftps' if secure else 'ftp'
            prefix = 'ftp-list-fallback' if legacy_list else scheme
            directory = root / prefix
            directory.mkdir()
            files = directory / 'base [1] %2F'
            files.mkdir()
            port = free_port()
            host = 'localhost' if secure else '127.0.0.1'
            endpoint = f'{scheme}://{host}:{port}/base%20%5B1%5D%20%252F'
            env = dict(os.environ, FTP_USER='rustclone-test', FTP_PASS='dummy-ftp-password',
                       RUSTCLONE_RCLONE_BIN=str(root / 'must-not-run-rclone'),
                       RUSTCLONE_CLUSTER_TOKEN='ftp-e2e-cluster-token', SSL_CERT_FILE=str(trust))
            config = root / f'{prefix}.toml'
            config.write_text('[services.ftp]\nkind="ftp"\n' + f'endpoint={json.dumps(endpoint)}\n'
                              'username_env="FTP_USER"\npassword_env="FTP_PASS"\n'
                              + ('' if secure else 'allow_plaintext=true\n'))
            processes = []
            log = (root / f'{prefix}.log').open('w')
            argv = [sys.executable, __file__, '--server-root', str(directory), '--port', str(port)]
            if secure:
                argv += ['--certificate', str(cert)]
            if legacy_list:
                argv += ['--legacy-list']
            server = subprocess.Popen(argv, env=env, stdout=log, stderr=log)
            processes.append(server)
            try:
                deadline = time.monotonic() + 20
                while True:
                    try:
                        with socket.create_connection(('127.0.0.1', port), timeout=1):
                            break
                    except OSError:
                        assert server.poll() is None, (root / f'{prefix}.log').read_text()
                        assert time.monotonic() < deadline, 'FTP server readiness timeout'
                        time.sleep(.05)

                def run(*argv, extra_env=None, ok=True, config_path=config):
                    result = subprocess.run([binary, '--config', str(config_path), *map(str, argv)],
                                            env=env if extra_env is None else dict(env, **extra_env),
                                            capture_output=True, timeout=120)
                    assert (result.returncode == 0) == ok, (argv, result.returncode, result.stderr.decode(errors='replace'))
                    return result.stdout

                src = root / (prefix + '-source')
                (src / '目录').mkdir(parents=True)
                fixtures = {'zero': b'', 'name [1] %2F ': b'literal raw name',
                            '目录/空 文件': b'hello\0world', 'large': bytes(range(251)) * 45000}
                for key, data in fixtures.items():
                    (src / key).write_bytes(data)
                run('copy', src, 'ftp:dryrun', '--dry-run')
                assert not (files / 'dryrun').exists()
                run('copy', 'ftp:missing-source/', root / 'missing-target', ok=False)
                assert not (files / 'missing-source').exists()
                assert not (root / 'missing-target').exists()
                passed.append(f'{prefix}: dry-run and missing source do not create directories')
                run('copy', src, 'ftp:copied', '--transfers', '3')
                run('check', '--download', src, 'ftp:copied')
                for key, data in fixtures.items():
                    assert (files / 'copied' / key).read_bytes() == data
                passed.append(f'{prefix}: zero-byte, unicode, brackets, percent sequences, trailing spaces and large-file publication')
                if args.rclone and not secure and not legacy_list:
                    reference=str(Path(args.rclone).resolve());password=subprocess.check_output([reference,'obscure',env['FTP_PASS']],env=env,text=True).strip();ini=root/'ftp-default.conf'
                    ini.write_text(f'[ftp]\ntype=ftp\nhost=127.0.0.1\nport={port}\nuser={env["FTP_USER"]}\npass={password}\nencoding=None\n')
                    for command in ['copyto','moveto']:
                        for same_time in [False,True]:
                            results=[]
                            for executable,label in [(binary,'rust'),(reference,'go')]:
                                local=root/f'default-{command}-{same_time}-{label}';local.write_bytes(b'good');os.utime(local,(1700000100,)*2)
                                target=files/local.name;target.write_bytes(b'evil');os.utime(target,((1700000100 if same_time else 1700000000),)*2)
                                p=subprocess.run([executable,'--config',str(ini),command,str(local),'ftp:base [1] %2F/'+local.name],env=env,capture_output=True,timeout=120);assert p.returncode==0,p.stderr
                                results.append((local.exists(),target.read_bytes(),target.stat().st_mtime_ns))
                            assert results[0]==results[1],(command,same_time,results)
                            passed.append(f'FTP default {command} same_time={same_time}: MFMT timestamp/data/source retention agree with upstream')
                run('copy', 'ftp:copied/', root / (prefix + '-roundtrip'))
                run('check', '--download', src, root / (prefix + '-roundtrip'))
                run('copyto', 'ftp:copied/name [1] %2F ', 'ftp:renamed/deep/file.bin')
                assert (files / 'renamed/deep/file.bin').read_bytes() == fixtures['name [1] %2F ']
                assert run('cat', 'ftp:copied/目录/空 文件', '--offset', '-6', '--count', '3') == b'\0wo'
                passed.append(f'{prefix}: roundtrip, renamed copyto and REST byte-range read')
                run('copyto',src/'name [1] %2F ','ftp:move-source/raw %2F ')
                run('moveto','ftp:move-source/raw %2F ','ftp:move-target/new name ')
                assert not (files/'move-source/raw %2F ').exists()
                assert (files/'move-target/new name ').read_bytes()==fixtures['name [1] %2F ']
                passed.append(f'{prefix}: native moveto verifies destination content before source removal')
                (files / 'copied/empty/deep').mkdir(parents=True)
                directories = json.loads(run('lsjson', 'ftp:copied/', '--recursive', '--dirs-only'))
                assert {d['Path'] for d in directories} == {'目录', 'empty', 'empty/deep'}
                size = json.loads(run('size', 'ftp:copied/', '--json'))
                assert size['bytes'] == sum(map(len, fixtures.values()))
                passed.append(f'{prefix}: UTC machine-readable listing, empty directories and size')
                extra = files / 'copied/extra'
                extra.write_bytes(b'delete only after copy succeeds')
                run('sync', src, 'ftp:copied')
                assert not extra.exists()
                extra.write_bytes(b'preserve after failed source scan')
                run('sync', 'ftp:missing-source/', 'ftp:copied', ok=False)
                assert extra.exists()
                run('copyto', src / 'zero', 'ftp:must-fail', extra_env={'FTP_PASS': 'wrong'}, ok=False)
                assert not (files / 'must-fail').exists()
                assert not list(files.rglob('.rustclone-upload-*.partial'))
                passed.append(f'{prefix}: sync deletion barrier, credential rejection and staging cleanup')
                test_env = dict(env, FTP_TEST_URL=endpoint,
                                CARGO_TARGET_DIR=env.get('CARGO_TARGET_DIR', str(Path('../../work/rustclone-target').resolve())))
                result = subprocess.run(['cargo', 'test', '--locked', '--test', 'ftp', '--', '--ignored'],
                                        env=test_env, capture_output=True, text=True, timeout=120)
                assert result.returncode == 0, (result.stdout, result.stderr)
                passed.append(f'{prefix}: multipart order, abort, truncation, empty overwrite and unsupported conditional-write contract')
                base = f'http://127.0.0.1:{free_port()}'
                coord = subprocess.Popen([binary, '--config', str(config), 'serve', '--listen', base[7:], '--db', str(root / (prefix + '.db'))],
                                         env=env, stdout=log, stderr=log)
                processes.append(coord)
                import urllib.error
                import urllib.request
                deadline = time.monotonic() + 20
                while True:
                    try:
                        urllib.request.urlopen(base + '/v1/jobs/missing', timeout=1)
                    except urllib.error.HTTPError as error:
                        if error.code == 401:
                            break
                    except OSError:
                        pass
                    assert time.monotonic() < deadline, 'coordinator readiness timeout'
                    time.sleep(.05)
                job = json.loads(run('submit', src, 'ftp:distributed', '--coordinator', base))['job_id']
                for _ in range(2):
                    processes.append(subprocess.Popen([binary, '--config', str(config), 'worker', '--coordinator', base, '--transfers', '2'],
                                                      env=env, stdout=log, stderr=log))
                status = json.loads(run('status', job, '--wait', '--coordinator', base))
                assert status['state'] == 'succeeded', status
                run('check', '--download', src, 'ftp:distributed')
                passed.append(f'{prefix}: two native worker processes without the upstream binary')
                for p in processes[1:]:
                    p.terminate()
                    p.wait(timeout=10)
                processes = processes[:1]
                if secure:
                    # Trust chain and hostname checks must both be enforced.
                    run('ls', 'ftp:copied/', extra_env={'SSL_CERT_FILE': str(root / 'missing-ca.pem'), 'SSL_CERT_DIR': str(root / 'missing-ca-dir')}, ok=False)
                    wrong = root / 'wrong-host.toml'
                    wrong.write_text(config.read_text().replace('ftps://localhost:', 'ftps://127.0.0.1:'))
                    run('ls', 'ftp:copied/', config_path=wrong, ok=False)
                    passed.append('ftps: trusted TLS works; unknown CA and hostname mismatch are rejected')
                elif args.rclone and not legacy_list:
                    legacy = root / 'rclone.conf'
                    legacy.write_text('[disk]\ntype=local\n')
                    mixed = root / 'bridge.toml'
                    mixed.write_text(f'rclone_config={json.dumps(str(legacy))}\n' + config.read_text()
                                     + '\n[bridges.legacy]\npath=' + json.dumps('disk:' + str(root / 'legacy')) + '\n')
                    run('copy', 'ftp:copied', 'legacy:', config_path=mixed,
                        extra_env={'RUSTCLONE_RCLONE_BIN': str(Path(args.rclone).resolve())})
                    for key, data in fixtures.items():
                        assert (root / 'legacy' / key).read_bytes() == data
                    passed.append('ftp: optional legacy bridge shares native FTP configuration and obscured password')
            finally:
                for p in reversed(processes):
                    if p.poll() is None:
                        p.terminate()
                        try:
                            p.wait(timeout=5)
                        except subprocess.TimeoutExpired:
                            p.kill()
                            p.wait()
                log.close()
    print(json.dumps({'passed': passed, 'server': 'independent pyftpdlib; FTP and explicit FTPS on loopback',
                      'tls': 'ephemeral test certificate trusted only through subprocess SSL_CERT_FILE; hostname verification enabled',
                      'native_binary_dependency': 'upstream binary deliberately unavailable during native scenarios'}, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
