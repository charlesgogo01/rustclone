#!/usr/bin/env python3
"""Crash the real master between pages/rows and exercise stale writers.
Use a dedicated disposable PostgreSQL database when passing --postgres-env.
"""
import argparse
import collections
import gzip
import hashlib
import json
import os
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from comparison_e2e import port, stop


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--binary', required=True, type=Path)
    parser.add_argument('--postgres-env')
    args = parser.parse_args()
    env = dict(os.environ, RUSTCLONE_CLUSTER_TOKEN='fixture-token-recovery-e2e')
    url = f'http://127.0.0.1:{port()}'
    blocked, release = threading.Event(), threading.Event()
    counts = collections.Counter()
    passed = []

    class Store(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def gate(self):
            blocked.set()
            release.wait(30)

        def do_GET(self):
            q = urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query)
            assert q['prefix'] == ['pages/']
            cursor = q.get('continuation-token', [''])[0]
            counts['page-'+cursor] += 1
            if cursor:
                assert cursor == 'opaque+token='
                self.gate()
            more = '' if cursor else '<NextContinuationToken>opaque+token=</NextContinuationToken>'
            start = 3 if cursor else 0
            rows = ''.join(f'<Contents><Key>pages/{i}</Key><Size>1</Size>'
                           '<LastModified>2026-01-01T00:00:00Z</LastModified>'
                           '<ETag>"abc"</ETag></Contents>' for i in range(start, start+3))
            body = (f'<ListBucketResult><Name>source-bucket</Name><Prefix>pages/</Prefix>'
                    f'<IsTruncated>{str(not cursor).lower()}</IsTruncated>{more}{rows}</ListBucketResult>').encode()
            self.send_response(200)
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            try:
                self.wfile.write(body)
            except OSError:
                pass

        def do_HEAD(self):
            key = self.path.split('/')[-1]
            counts[key] += 1
            if key == '016':
                self.gate()
            if key == 'slow' and counts[key] == 1:
                self.send_response(503)
                self.send_header('Content-Length', '0')
                self.end_headers()
                return
            self.send_response(200)
            self.send_header('Content-Length', '1')
            self.send_header('Last-Modified', 'Thu, 01 Jan 2026 00:00:00 GMT')
            self.send_header('ETag', '"abc"')
            self.end_headers()

    service = ThreadingHTTPServer(('127.0.0.1', 0), Store)
    service.request_queue_size = 64
    threading.Thread(target=service.serve_forever, daemon=True).start()
    with tempfile.TemporaryDirectory() as d:
        root = Path(d)
        config = root/'storage.toml'
        config.write_text(f'''[runtime.adaptive]
enabled=true
latency_ms=500
[remotes.src]
kind="s3"
unsigned=true
allow_http=true
region="us-east-1"
endpoint="http://127.0.0.1:{service.server_port}"
bucket="source-bucket"
''')
        cmd = [args.binary.resolve(), '--config', config]
        backend = ['--postgres-env', args.postgres_env] if args.postgres_env else ['--db', root/'jobs.db']
        processes = []
        headers = {'Authorization': 'Bearer '+env['RUSTCLONE_CLUSTER_TOKEN'],
                   'Content-Type': 'application/json', 'X-Rustclone-Protocol': '4'}
        for name in ('Publication', 'File-Jobs', 'Local-Rename', 'Transfer', 'Obs', 'Default-Comparison',
                     'Comparison', 'Stored-Hashes', 'Cloud-Hashes', 'Update', 'Extended-Hashes', 'Crypt'):
            headers['X-Rustclone-'+name] = '1'

        def rpc(path, data=None, expected=200):
            req = urllib.request.Request(url+path, headers=headers, data=None if data is None else json.dumps(data).encode())
            try:
                with urllib.request.urlopen(req, timeout=5) as response:
                    assert expected == 200
                    return response.read().decode() if path == '/metrics' else json.load(response)
            except urllib.error.HTTPError as e:
                assert e.code == expected, (e.code, e.read())

        def wait(fn):
            for _ in range(240):
                try:
                    answer = fn()
                    if answer:
                        return answer
                except OSError:
                    pass
                time.sleep(.05)
            raise AssertionError('timed out')

        def master():
            proc = subprocess.Popen(cmd+['master', '--listen', url[7:], '--lease-seconds', '1',
                                        '--resume-scans', '--strict-fencing']+backend, env=env)
            processes.append(proc)
            wait(lambda: rpc('/v1/capabilities'))
            return proc

        def submit(src, dest, *extra):
            data = subprocess.check_output(cmd+['submit', src, dest, '--coordinator', url, *extra], env=env, timeout=15)
            return '/v1/jobs/'+json.loads(data)['job_id']

        def cancel(path):
            rpc(path+'/cancel', {'workers_stopped': True})

        try:
            proc = master()
            try:
                urllib.request.urlopen(url+'/metrics')
                raise AssertionError('metrics require cluster authentication')
            except urllib.error.HTTPError as e:
                assert e.code == 401
            req = urllib.request.Request(url+'/v1/claim', headers={
                k:v for k,v in headers.items() if k != 'X-Rustclone-Publication'
            }, data=b'{}')
            try:
                urllib.request.urlopen(req, timeout=5)
                raise AssertionError('legacy worker must upgrade')
            except urllib.error.HTTPError as e:
                assert e.code == 426
            path = submit('src:pages/', root/'pages')
            assert blocked.wait(10) and rpc(path)['pending'] == 3
            labels = '{job_id="'+path.split('/')[-1]+'"} '
            stats = rpc('/metrics')
            assert 'rustclone_eta_seconds'+labels+'NaN' in stats
            assert 'rustclone_scanned_objects'+labels+'3' in stats
            proc.kill(); proc.wait(timeout=10)
            release.set()
            proc = master()
            wait(lambda: rpc(path)['state'] == 'running')
            assert counts['page-'] == 1 and counts['page-opaque+token='] == 2, counts
            assert rpc(path)['pending'] == 6
            cancel(path)
            passed.append('restart uses opaque LIST token, preserving the same job and six unique tasks')

            for changed, manifest in ((False, False), (True, False), (False, True)):
                blocked.clear()
                release.clear()
                counts.clear()
                lists = root/f'lists-{changed}-{manifest}'
                lists.mkdir()
                report = lists/'rows.csv'
                report.write_text('Key,Size\n'+''.join(f'{i:03},1\n' for i in range(40)))
                if manifest:
                    payload = gzip.compress(''.join(
                        f'source-bucket,items/{i:03},1\n' for i in range(40)
                    ).encode())
                    (lists/'report.csv.gz').write_bytes(payload)
                    doc = {'sourceBucket':'source-bucket','fileFormat':'CSV',
                           'fileSchema':'Bucket,Key,Size','files':[
                               {'key':'report.csv.gz','size':len(payload),'inventoriedRecord':40,
                                'MD5checksum':hashlib.md5(payload).hexdigest()}]}
                    location = lists/'manifest.json'
                    location.write_text(json.dumps(doc))
                    path = submit('src:items/', root/'from-manifest', '--inventory-manifest', location)
                else:
                    path = submit('src:items/', root/f'rows-{changed}', '--list-directory', lists)
                assert blocked.wait(10)
                wait(lambda: rpc(path)['pending'] >= 16)
                time.sleep(.1)
                proc.kill(); proc.wait(timeout=10)
                if changed:
                    report.write_text('Key,Size\nother,1\n')
                release.set()
                proc = master()
                wait(lambda: rpc(path)['state'] != 'scanning')
                status = rpc(path)
                if changed:
                    assert status['state']=='failed' and 'changed' in status['scan_error'], status
                else:
                    assert status['pending']==40 and counts['000']==1, (status, counts)
                cancel(path)
            passed.append('report recovery skips committed HEAD checks and rejects a changed CSV')

            passed.append('Manifest alone recovers the row checkpoint of a gzip report and verifies the MD5')
            lists = root/'throttle'
            lists.mkdir()
            (lists/'keys.txt').write_text('slow\n')
            path = submit('src:items/', root/'adaptive', '--list-directory', lists)
            wait(lambda: 'rustclone_scan_throttles_total 1\n' in rpc('/metrics'))
            assert 'rustclone_scan_concurrency_limit 4\n' in rpc('/metrics')
            wait(lambda: rpc(path)['state'] != 'scanning')
            cancel(path)
            passed.append('503 inside a retried HEAD reduces the metadata window and is visible in Prometheus')

            src = root/'src'
            src.mkdir()
            (src/'data').write_bytes(b'abc')
            path = submit(src, root/'out')
            wait(lambda: rpc(path)['state'] == 'running')
            first = rpc('/v1/claim', {})['lease']
            key = {k:first[k] for k in ('task_id','token')}
            time.sleep(1.1)
            second = rpc('/v1/claim', {})['lease']
            assert first['task_id']==second['task_id'] and first['token']!=second['token']
            rpc('/v1/publish', key, 409)
            key['token'] = second['token']
            assert rpc('/v1/publish', key)
            assert not rpc('/v1/release', key)
            time.sleep(1.1)
            assert rpc('/v1/claim', {})['lease'] is None and rpc(path)['state']=='failed'
            assert 'rustclone_failure_ratio{job_id="'+path.split('/')[-1]+'"} 1' in rpc('/metrics')
            rpc(path+'/retry', {}, 400)
            cancel(path)
            passed.append('expired tokens cannot publish, lost publication permits block automatic reassignment')

            big = root/'big'
            big.mkdir()
            with (big/'sample').open('wb') as output:
                output.truncate(16*1024*1024)
            path = submit(big, root/'upload')
            wait(lambda: rpc(path)['state']=='running')
            lease = rpc('/v1/claim', {})['lease']
            key = {k:lease[k] for k in ('task_id','token')}
            def upload(operation, expected=200, **kw):
                return rpc('/v1/upload', dict(key, command=dict(operation=operation, **kw)), expected)
            part_size = 8*1024*1024
            upload('begin', upload_id='opaque', part_size=part_size)
            part = dict(size=part_size, sha256='a'*64, etag='opaque')
            upload('part', upload_id='opaque', index=0, part=part)
            assert upload('load')['parts']['0']==part
            upload('part', 400, upload_id='opaque', index=0, part=dict(part,etag='changed'))
            upload('reset', upload_id='opaque')
            assert upload('load') is None
            cancel(path)
            passed.append('large transfer checkpoint validates immutable part receipts and resets atomically')

            path = submit(src, root/'final')
            original = config.read_text()
            def limits(n):
                replacement = config.with_suffix('.tmp')
                replacement.write_text(f'[runtime]\njob_transfers={n}\n'+original)
                replacement.replace(config)
                wait(lambda: rpc(path).get('concurrency_limit') == n)
            limits(0)
            assert rpc('/v1/claim', {})['lease'] is None
            for n in range(2):
                worker = subprocess.Popen(cmd+['worker','--coordinator',url,'--transfers','2',
                                               '--worker-id', f'node-{n}'],env=env)
                processes.append(worker)
            limits(2)
            wait(lambda: rpc(path)['state']=='succeeded')
            assert (root/'final'/'data').read_bytes()==b'abc'
            assert 'rustclone_transferred_bytes{job_id="'+path.split('/')[-1]+'"} 3\n' in rpc('/metrics')
            passed.append('real worker publishes bytes and authenticated metrics report verified throughput')
            dest = root/'final'
            (dest/'extra').write_text('extra')
            files = {str(n): str(n).encode() for n in range(8)}
            files['data'] = b'abc'
            for name, body in files.items():
                (src/name).write_bytes(body)
            for mode in ('sync','move'):
                path = submit(src, dest, '--mode', mode)
                wait(lambda: rpc(path)['state'] in ('succeeded','failed'))
                assert rpc(path)['state']=='succeeded', rpc(path)
                assert {f.name:f.read_bytes() for f in dest.iterdir()} == files
            assert not list(src.iterdir())
            passed.append('hot pause/resume, two workers, sync and move preserve the complete file set')
        finally:
            release.set()
            for proc in reversed(processes):
                stop(proc)
            service.shutdown()
            service.server_close()
    print(json.dumps({'passed':passed},indent=2))


if __name__ == '__main__':
    main()
