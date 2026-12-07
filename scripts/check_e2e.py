#!/usr/bin/env python3
"""Pinned upstream check parity, metadata-only reads, and versioned leased checks."""
import argparse, base64, hashlib, json, os, sqlite3, subprocess, sys, tempfile, threading, time, urllib.error, urllib.parse, urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from comparison_e2e import port, stop


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--binary', required=True)
    ap.add_argument('--rclone', required=True)
    ap.add_argument('--previous-binary')
    args = ap.parse_args()
    native = str(Path(args.binary).resolve())
    reference = str(Path(args.rclone).resolve())
    previous = str(Path(args.previous_binary).resolve()) if args.previous_binary else None
    if previous:
        assert subprocess.check_output([previous, '--version'], text=True).strip() == 'rustclone 0.19.0'
    import boto3
    from botocore.config import Config as BotoConfig
    env = {k: v for k, v in os.environ.items() if not k.startswith(('RCLONE_', 'AWS_'))}
    env.update(RUSTCLONE_RCLONE_BIN='/must-not-run-rclone', RUSTCLONE_CLUSTER_TOKEN='check-fixture-cluster-token', CHECK_AK='fixture', CHECK_SK='fixture-secret')
    passed, not_run, processes, servers = [], [], [], []
    with tempfile.TemporaryDirectory(prefix='rustclone-check-') as tmp, open(Path(tmp)/'services.log', 'w') as log:
        root = Path(tmp)
        config = root/'native.toml'
        rc = root/'rclone.conf'
        coord_port, moto_port, gate_port = port(), port(), port()
        url, moto_url, endpoint = [f'http://127.0.0.1:{p}' for p in [coord_port, moto_port, gate_port]]
        db = root/'queue.db'
        gate = {'deny': True, 'reads': 0, 'heads': 0, 'etag': {}, 'metadata': {}}
        config.write_text(f'[remotes.objects]\nkind="s3"\nendpoint="{endpoint}"\nregion="us-east-1"\nbucket="check-fixture"\naccess_key_env="CHECK_AK"\nsecret_key_env="CHECK_SK"\nallow_http=true\n')
        rc.write_text(f'[objects]\ntype=s3\nprovider=Other\nendpoint={endpoint}\nregion=us-east-1\naccess_key_id=fixture\nsecret_access_key=fixture-secret\nforce_path_style=true\nno_check_bucket=true\n')
        def run(*argv, binary=native, ok=True, settings=None, extra_env=None):
            p = subprocess.run([binary, '--config', str(settings or (rc if binary == reference else config)), *map(str, argv)], env=dict(env, **(extra_env or {})), capture_output=True, timeout=180)
            assert (p.returncode == 0) == ok, (argv, p.returncode, p.stderr.decode(errors='replace'), (root/'services.log').read_text()[-1200:])
            return p.stdout, p.stderr
        def remote(key, binary=native):
            return 'objects:'+('check-fixture/' if binary == reference else '')+key
        def rpc(path, data=None, headers=None):
            req = urllib.request.Request(url+path, data=json.dumps(data).encode() if data is not None else None, headers={'Authorization': 'Bearer '+env['RUSTCLONE_CLUSTER_TOKEN'], 'Content-Type': 'application/json', **(headers or {})})
            return json.load(urllib.request.urlopen(req, timeout=30))
        def coord(binary=native):
            p = subprocess.Popen([binary, '--config', str(config), 'serve', '--listen', f'127.0.0.1:{coord_port}', '--db', str(db), '--lease-seconds', '1', '--max-attempts', '1'], env=env, stdout=log, stderr=log)
            processes.append(p)
            deadline = time.monotonic()+20
            while True:
                try:
                    urllib.request.urlopen(url+'/v1/jobs/missing', timeout=.2)
                except urllib.error.HTTPError as e:
                    if e.code == 401:
                        return p
                except OSError:
                    pass
                assert p.poll() is None and time.monotonic() < deadline
                time.sleep(.05)
        def worker(binary=native, idle=False):
            argv = [binary, '--config', str(config), 'worker', '--coordinator', url, '--transfers', '1']
            if idle:
                argv += ['--idle-exit-seconds', '1']
            p = subprocess.Popen(argv, env=env, stdout=log, stderr=log)
            processes.append(p)
            return p
        class Relay(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass
            def request(self):
                parsed = urllib.parse.urlsplit(self.path)
                key = urllib.parse.unquote(parsed.path).removeprefix('/check-fixture/')
                if self.command == 'GET' and parsed.path.startswith('/check-fixture/') and key:
                    gate['reads'] += 1
                    if gate['deny']:
                        self.send_response(403); self.send_header('Content-Length', '0'); self.end_headers(); return
                if self.command == 'HEAD':
                    gate['heads'] += 1
                req = urllib.request.Request(moto_url+self.path, headers={k: v for k, v in self.headers.items() if k.lower() not in ('host', 'connection')}, method=self.command)
                try:
                    response = urllib.request.urlopen(req, timeout=30)
                except urllib.error.HTTPError as e:
                    response = e
                data = response.read()
                self.send_response(response.status)
                for k, v in response.headers.items():
                    if k.lower() in ('server', 'date', 'connection', 'transfer-encoding', 'content-length'):
                        continue
                    if self.command == 'HEAD' and k.lower() == 'etag' and key in gate['etag']:
                        v = '"'+gate['etag'][key]+'"'
                    if self.command == 'HEAD' and k.lower() == 'x-amz-meta-md5chksum' and key in gate['metadata']:
                        continue
                    self.send_header(k, v)
                if self.command == 'HEAD' and key in gate['metadata'] and gate['metadata'][key] is not None:
                    self.send_header('x-amz-meta-md5chksum', gate['metadata'][key])
                self.send_header('Content-Length', response.headers.get('Content-Length', '0') if self.command == 'HEAD' else str(len(data)))
                self.end_headers()
                if self.command != 'HEAD':
                    self.wfile.write(data)
            do_GET = do_HEAD = request
        try:
            src, dst = root/'source', root/'target'
            src.mkdir(); dst.mkdir()
            for key in ['same', 'same-size-different', 'size-different', 'source-only']:
                (src/key).write_bytes(b'good')
            for key, data in [('same', b'good'), ('same-size-different', b'evil'), ('size-different', b'larger'), ('target-only', b'extra')]:
                (dst/key).write_bytes(data)
            for flags, success in [([], False), (['--one-way'], False), (['--size-only'], False), (['--download'], False), (['--size-only', '--download', '--one-way'], False)]:
                for binary in [native, reference]:
                    _, errors = run('check', src, dst, *flags, binary=binary, ok=success)
                    if binary == native:
                        for name in ['size-different', 'source-only']:
                            assert name.encode() in errors
                        if '--one-way' not in flags:
                            assert b'target-only' in errors
                passed.append('local mixed missing/extra/content differences match upstream: '+str(flags))
            (dst/'same-size-different').write_bytes(b'good'); (dst/'size-different').write_bytes(b'good'); (dst/'source-only').write_bytes(b'good')
            for flags, success in [([], False), (['--one-way'], True), (['--one-way=false'], False), (['--one-way=TRUE', '--download=1'], True)]:
                for binary in [native, reference]:
                    run('check', src, dst, *flags, binary=binary, ok=success)
                passed.append('local one-way boolean and download parity: '+str(flags))
            run('submit', src, dst, '--download', '--coordinator', url, ok=False)
            passed.append('check-only submission flags reject copy mode before network access')
            moto = subprocess.Popen([sys.executable, '-m', 'moto.server', '-H', '127.0.0.1', '-p', str(moto_port)], env=env, stdout=log, stderr=log)
            processes.append(moto)
            deadline = time.monotonic()+30
            while True:
                try:
                    urllib.request.urlopen(moto_url, timeout=.2); break
                except OSError:
                    assert moto.poll() is None and time.monotonic() < deadline
                    time.sleep(.05)
            server = ThreadingHTTPServer(('127.0.0.1', gate_port), Relay)
            servers.append(server); threading.Thread(target=server.serve_forever, daemon=True).start()
            s3 = boto3.client('s3', endpoint_url=moto_url, region_name='us-east-1', aws_access_key_id='fixture', aws_secret_access_key='fixture-secret', config=BotoConfig(s3={'addressing_style': 'path'}))
            s3.create_bucket(Bucket='check-fixture')
            local = root/'local'; local.mkdir(); (local/'file').write_bytes(b'good')
            def put(prefix, data):
                if prefix == 'missing-hash':
                    upload = s3.create_multipart_upload(Bucket='check-fixture', Key=prefix+'/file')['UploadId']
                    part = s3.upload_part(Bucket='check-fixture', Key=prefix+'/file', UploadId=upload, PartNumber=1, Body=data)
                    s3.complete_multipart_upload(Bucket='check-fixture', Key=prefix+'/file', UploadId=upload, MultipartUpload={'Parts': [{'PartNumber': 1, 'ETag': part['ETag']}]})
                else:
                    s3.put_object(Bucket='check-fixture', Key=prefix+'/file', Body=data)
            for kind, data, expected in [('match', b'good', True), ('different', b'evil', False), ('missing-hash', b'evil', True), ('metadata-hash', b'evil', False), ('invalid-metadata', b'good', True)]:
                put(kind, data)
                key = kind+'/file'
                if kind in ('metadata-hash', 'invalid-metadata'):
                    gate['metadata'][key] = base64.b64encode(hashlib.md5(data).digest()).decode() if kind == 'metadata-hash' else 'invalid-base64!'
                before = gate['reads']
                for binary in [native, reference]:
                    run('check', local, remote(kind, binary), binary=binary, ok=expected)
                assert gate['reads'] == before
                passed.append('S3 '+kind+' check matches actual upstream with all object data GETs denied')
            for binary in [native, reference]:
                before = gate['reads']; run('check', local, remote('different', binary), '--download', '--size-only', binary=binary)
                assert gate['reads'] == before
            passed.append('size-only takes priority over download without any data GETs')
            put('larger', b'longer')
            for binary in [native, reference]:
                before = gate['reads']; run('check', local, remote('larger', binary), '--download', binary=binary, ok=False)
                assert gate['reads'] == before
            passed.append('size mismatch rejects download checks before either remote data stream is opened')
            gate['deny'] = False
            for kind, success in [('match', True), ('missing-hash', False)]:
                for binary in [native, reference]:
                    before = gate['reads']; run('check', local, remote(kind, binary), '--download', binary=binary, ok=success)
                    assert gate['reads'] > before
                passed.append('download reads actual S3 content despite missing MD5: '+kind)
            gate['deny'] = True
            bridge = root/'bridge'; bridge.mkdir(); (bridge/'file').write_bytes(b'good')
            legacy = root/'legacy.conf'; legacy.write_text('[disk]\ntype=local\n')
            mixed = root/'mixed.toml'; mixed.write_text(f'rclone_config={json.dumps(str(legacy))}\n[bridges.legacy]\npath={json.dumps("disk:"+str(bridge))}\n')
            (local/'nested dir').mkdir(); (bridge/'nested dir').mkdir()
            (local/'nested dir/name [1]').write_bytes(b'nested'); (bridge/'nested dir/name [1]').write_bytes(b'nested')
            run('check', local, 'legacy:', settings=mixed, extra_env={'RUSTCLONE_RCLONE_BIN': reference})
            (bridge/'file').write_bytes(b'evil')
            run('check', local, 'legacy:', settings=mixed, extra_env={'RUSTCLONE_RCLONE_BIN': reference}, ok=False)
            passed.append('explicit bridge checks nested names through upstream hash selection and detects same-size differences')
            (local/'nested dir/name [1]').unlink(); (local/'nested dir').rmdir()
            if previous:
                coordinator = coord(previous)
                run('submit', local, remote('match'), '--mode', 'check', '--coordinator', url, ok=False)
                with sqlite3.connect(db) as c:
                    assert c.execute('SELECT COUNT(*) FROM jobs').fetchone()[0] == 0
                stop(coordinator)
                passed.append('current check client rejects actual v0.19 coordinator before creating a job')
            else:
                not_run.append('actual v0.19 coordinator and Worker compatibility')
            coordinator = coord()
            job = json.loads(run('submit', local, remote('match'), '--mode', 'check', '--coordinator', url)[0])['job_id']
            old_headers = {'X-Rustclone-Protocol': '4', 'X-Rustclone-Transfer': '1', 'X-Rustclone-Stored-Hashes': '1', 'X-Rustclone-Cloud-Hashes': '1'}
            assert rpc('/v1/claim', {}, old_headers)['lease'] is None
            if previous:
                gate['deny'] = False
                legacy_source = root/'legacy-client-source'; legacy_source.mkdir(); (legacy_source/'file').write_bytes(b'good'); put('legacy-match', b'good')
                legacy_job = json.loads(run('submit', legacy_source, remote('legacy-match'), '--mode', 'check', '--coordinator', url, binary=previous)[0])['job_id']
                old_worker = worker(previous, idle=True); assert old_worker.wait(timeout=10) == 0
                assert rpc('/v1/jobs/'+legacy_job)['state'] == 'succeeded'
                gate['deny'] = True
                passed.append('actual v0.19 client and Worker still complete legacy download-check jobs on the current coordinator')
            with sqlite3.connect(db) as c:
                assert c.execute('SELECT SUM(attempts) FROM tasks WHERE job_id=?', (job,)).fetchone()[0] == 0
            stop(coordinator); coordinator = coord()
            workers = [worker(), worker()]
            status = json.loads(run('status', job, '--wait', '--coordinator', url)[0]); assert status['state'] == 'succeeded', status
            passed.append('frozen check task survives coordinator restart; actual old Worker cannot lease it; current Workers check without object downloads')
            for w in workers:
                stop(w)
            # More than one manifest page; a failed object must not strand later tasks.
            many_src, many_dst = root/'many-src', root/'many-dst'; many_src.mkdir(); many_dst.mkdir()
            for n in range(130):
                (many_src/f'file-{n:03}').write_bytes(b'good'); (many_dst/f'file-{n:03}').write_bytes(b'evil' if n < 3 else b'good')
            (many_dst/'extra').write_bytes(b'extra')
            job = json.loads(run('submit', many_src, many_dst, '--mode', 'check', '--download', '--coordinator', url)[0])['job_id']
            stop(coordinator); coordinator = coord(); workers = [worker(), worker()]
            status = json.loads(run('status', job, '--wait', '--coordinator', url, ok=False)[0])
            assert (status['state'], status['done'], status['failed'], status['pending']) == ('failed', 127, 4, 0), status
            with sqlite3.connect(db) as c:
                for body, in c.execute('SELECT body FROM tasks WHERE job_id=?', (job,)):
                    assert json.loads(body)['transfer']['check']['download'] is True
            passed.append('131 streamed distributed checks finish every match/difference/extra after restart with download rule frozen')
            for w in workers:
                stop(w)
            job = json.loads(run('submit', local, remote('match'), '--mode', 'check', '--one-way', '--coordinator', url)[0])['job_id']
            for invalid in [{'download': False, 'one_way': False, 'hash': 'none'}, {'download': True}]:
                mode = 'check' if 'hash' in invalid else 'copy'
                try:
                    rpc('/v1/jobs', {'source': str(local), 'destination': remote('match'), 'mode': mode, 'transfer': {'check': invalid}}, {'X-Rustclone-Submission': '12'})
                    raise AssertionError('invalid request accepted')
                except urllib.error.HTTPError as e:
                    assert e.code == 400
            passed.append('coordinator rejects client-injected backend capabilities and check semantics on copy tasks')
            workers = [worker(), worker()]
            status = json.loads(run('status', job, '--wait', '--coordinator', url)[0]); assert status['state'] == 'succeeded'
        finally:
            for p in reversed(processes):
                stop(p)
            for server in servers:
                server.shutdown(); server.server_close()
    print(json.dumps({'passed': passed, 'not_run': not_run, 'reference': 'actual Rclone v1.76.0', 'scope': 'native local/S3 plus explicit bridge; independent Moto with denied object reads and real coordinator/Worker processes'}, indent=2))


if __name__ == '__main__':
    main()
