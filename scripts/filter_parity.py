#!/usr/bin/env python3
"""Compare native filtering with the pinned upstream executable, then test durable jobs."""
import argparse
import json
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
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--binary', default='target/debug/rustclone')
    parser.add_argument('--rclone', required=True)
    args = parser.parse_args()
    native, reference = str(Path(args.binary).resolve()), str(Path(args.rclone).resolve())
    passed = []
    with tempfile.TemporaryDirectory(prefix='filter-parity-') as tmp:
        root = Path(tmp)
        source = root / 'source'
        (source / 'dir/sub').mkdir(parents=True)
        (source / 'other/empty').mkdir(parents=True)
        data = {'a.txt': b'a', 'b.tmp': b'temp', 'A12.txt': b'upper', '[raw].txt': b'brackets',
                'space .txt ': b'raw name', 'large.bin': b'L' * 1300, 'empty': b'',
                'dir/keep.txt': b'keep', 'dir/no.tmp': b'private', 'dir/sub/deep.txt': b'deep',
                'other/b.txt': b'other', 'other/中文.TXT': b'unicode', '１２.txt': b'wide', '&.txt': b'ampersand'}
        for name, content in data.items():
            (source / name).write_bytes(content)
        env = dict(os.environ, RUSTCLONE_RCLONE_BIN=str(root / 'must-not-run-rclone'),
                   RUSTCLONE_CLUSTER_TOKEN='filter-fixture-cluster-token')

        def run(binary, *argv, ok=True, stdin=None):
            result = subprocess.run([binary, *map(str, argv)], env=env, input=stdin,
                                    capture_output=True, timeout=90)
            assert (result.returncode == 0) == ok, (argv, result.returncode, result.stderr.decode(errors='replace'))
            return result.stdout

        normal = root / 'files.txt'
        normal.write_text('# comment\n  dir/keep.txt \n/a.txt\nmissing\n')
        empty_list=root/'empty-list.txt'
        empty_list.write_text('')
        raw = root / 'raw.txt'
        raw.write_text('space .txt \nother/中文.TXT\n')
        nul = root / 'nul.txt'
        nul.write_bytes(b'dir/sub/deep.txt\0a.txt\0')
        rules = root / 'rules.txt'
        rules.write_text('# ignored\n+ /dir/**\n- **\n')
        include = root / 'include.txt'
        include.write_text('# ignored\n*.txt\n')
        exclude = root / 'exclude.txt'
        exclude.write_text('; ignored\ndir/\n')
        cases = [[], ['--exclude', '*.tmp'], ['--include', '*.txt'], ['--include', '/a.txt'],
                 ['--include', '/dir/**'], ['--include', 'dir/**'], ['--filter', '- dir/'],
                 ['--filter', '+ dir/keep.txt', '--filter', '- dir/'],
                 ['--include', '**/*.txt'], ['--filter', '+ /dir/**', '--filter', '- **'],
                 ['--include', '{*.txt,*.bin}'], ['--include', '{{[A-Z][0-9]{2}}}.txt'],
                 ['--include', r'\[raw\].txt'], ['--include', '[!a-c]*.txt'],
                 ['--include', r'{{\d+}}.txt'], ['--include', '[a&&b].txt'],
                 ['--include', r'{{\Q[raw]\E}}.txt'],
                 ['--ignore-case', '--include', '*.TXT'], ['--max-depth', '0'],
                 ['--max-depth', '1'], ['--max-depth', '2'], ['--max-depth', '-1'],
                 ['--min-size', '1'], ['--min-size', '1B', '--max-size', '4B'],
                 ['--min-size', '0B', '--max-size', 'off'],
                 ['--include', '*', '--exclude', '*.txt'],
                 ['--filter', '- **', '--filter', '!', '--filter', '- *.tmp'],
                 ['--filter', '+ {dir/sub,other}/**', '--filter', '- **'],
                 ['--include', 'dir/'], ['--filter', '- **'],
                 ['--files-from', normal], ['--files-from-raw', raw], ['--files-from0', nul],
                 ['--files-from', normal, '--max-depth', '1'], ['--filter-from', rules],
                 ['--include-from', include], ['--exclude-from', exclude],
                 ['--files-from',normal,'--exclude','**','--filter','!'], ['--files-from',empty_list]]
        for flags in cases:
            for command, extra in [('ls', []), ('lsf', ['--recursive'])]:
                left = run(native, command, source, *extra, *flags)
                right = run(reference, command, source, *extra, *flags)
                assert sorted(left.splitlines()) == sorted(right.splitlines()), (command, flags, left, right)
            passed.append('ls/recursive lsf: ' + ' '.join(map(str, flags)))
        for command, extra in [('size', ['--json']), ('md5sum', ['--download']),
                               ('lsjson', ['--recursive', '--no-modtime', '--no-mimetype'])]:
            flags = ['--include', '*.txt', '--max-depth', '2']
            left = run(native, command, source, *extra, *flags)
            right = run(reference, command, source, *extra, *flags)
            if command == 'size':
                a, b = json.loads(left), json.loads(right)
                assert (a['count'], a['bytes']) == (b['count'], b['bytes'])
            elif command == 'lsjson':
                fields = ('Path', 'Name', 'Size', 'IsDir')
                normalize = lambda rows: sorted(tuple(row[f] for f in fields) for row in rows)
                assert normalize(json.loads(left)) == normalize(json.loads(right)), (left, right)
            else:
                assert sorted(left.splitlines()) == sorted(right.splitlines())
            passed.append(command + ' shares native filters')
        for flags in [[], ['--max-depth', '0']]:
            assert run(native, 'ls', source / 'a.txt', *flags) == run(reference, 'ls', source / 'a.txt', *flags)
        for binary in (native,reference):
            run(binary,'ls',source/'a.txt','--exclude','**',ok=False)
        passed.append('explicit file sources use the same filtering semantics')
        stdin = b'a.txt\ndir/keep.txt\n'
        assert sorted(run(native, 'ls', source, '--files-from', '-', stdin=stdin).splitlines()) == sorted(
            run(reference, 'ls', source, '--files-from', '-', stdin=stdin).splitlines())
        passed.append('files-from stdin is resolved before execution')
        assert sorted(run(native,'--include','*.txt','ls',source).splitlines())==sorted(
            run(reference,'--include','*.txt','ls',source).splitlines())
        assert run(native,'cat',source,'--include','/a.txt')==run(reference,'cat',source,'--include','/a.txt')
        passed.append('global flag placement and filtered cat match upstream')

        def manifest(path):
            return {str(p.relative_to(path)): p.read_bytes() for p in path.rglob('*') if p.is_file()}

        for index, flags in enumerate([['--include', '*.txt'], ['--exclude', 'dir/'],
                                       ['--max-depth', '1'], ['--min-size', '1'],
                                       ['--include', '*.txt', '--delete-excluded'],
                                       ['--max-depth', '1', '--delete-excluded'],
                                       ['--files-from', normal], ['--files-from', normal, '--delete-excluded'],
                                       ['--files-from',empty_list,'--delete-excluded']]):
            left, right = root / f'left-{index}', root / f'right-{index}'
            for dest in (left, right):
                (dest / 'dir/sub').mkdir(parents=True)
                for name, content in {'a.txt': b'old', 'extra.txt': b'extra', 'extra.tmp': b'excluded',
                                      'dir/old.txt': b'old', 'dir/sub/stale.txt': b'stale', 'large.bin': b'x'}.items():
                    (dest / name).write_bytes(content)
            run(native, 'sync', source, left, *flags)
            run(reference, 'sync', source, right, *flags)
            assert manifest(left) == manifest(right), (flags, manifest(left).keys(), manifest(right).keys())
            passed.append('sync deletion parity: ' + ' '.join(map(str, flags)))
        absent = root / 'must-remain-absent'
        for pattern in ['***', '[!]', '{x,y', '{{x']:
            run(native, 'copy', source, absent, '--include', pattern, ok=False)
            assert not absent.exists()
        passed.append('malformed rules fail before destination creation')

        # An older coordinator may silently ignore unknown JSON fields. Never POST
        # a filtered job unless it advertises support first.
        class OldCoordinator(BaseHTTPRequestHandler):
            posts = 0
            def log_message(self, *args):
                pass
            def do_GET(self):
                self.send_error(404)
            def do_POST(self):
                type(self).posts += 1
                self.send_error(500)
        old = ThreadingHTTPServer(('127.0.0.1', 0), OldCoordinator)
        thread = threading.Thread(target=old.serve_forever, daemon=True)
        thread.start()
        try:
            run(native, 'submit', source, absent, '--include', '*.txt', '--coordinator',
                f'http://127.0.0.1:{old.server_port}', ok=False)
            assert OldCoordinator.posts == 0
        finally:
            old.shutdown()
            old.server_close()
            thread.join()
        passed.append('old coordinator rejected before posting filtered work')

        with socket.socket() as sock:
            sock.bind(('127.0.0.1', 0))
            port = sock.getsockname()[1]
        base = f'http://127.0.0.1:{port}'
        processes = []
        log = (root / 'cluster.log').open('w')
        db = root / 'queue.db'
        def coordinator():
            return subprocess.Popen([native, 'serve', '--listen', base[7:], '--db', str(db)],
                                    env=env, stdout=log, stderr=log)
        def ready():
            deadline = time.monotonic() + 15
            while True:
                try:
                    urllib.request.urlopen(base + '/v1/capabilities', timeout=1)
                except urllib.error.HTTPError as error:
                    if error.code == 401:
                        return
                except OSError:
                    pass
                assert time.monotonic() < deadline
                time.sleep(.05)
        try:
            coord = coordinator()
            processes.append(coord)
            ready()
            # The server must also reject callers bypassing the guarded client.
            for filters, header, expected in [({'rules':['- **']},None,426),
                                               ({'rules':['malformed']},'3',400),
                                               ({'unknown_option':True},'3',422)]:
                request=urllib.request.Request(base+'/v1/jobs',data=json.dumps({
                    'source':str(source),'destination':str(absent),'mode':'sync','filters':filters}).encode(),
                    headers={'Authorization':'Bearer '+env['RUSTCLONE_CLUSTER_TOKEN'],'Content-Type':'application/json'},method='POST')
                if header:
                    request.add_header('X-Rustclone-Submission',header)
                try:
                    urllib.request.urlopen(request,timeout=5)
                    raise AssertionError('unsafe submission accepted')
                except urllib.error.HTTPError as error:
                    assert error.code==expected,(error.code,error.read())
            with sqlite3.connect(db) as connection:
                assert connection.execute('select count(*) from jobs').fetchone()[0]==0
            assert not absent.exists()
            passed.append('API rejects missing negotiation, malformed rules and unknown fields before queuing')
            destination = root / 'distributed'
            destination.mkdir()
            (destination / 'extra.tmp').write_bytes(b'preserve')
            (destination / 'extra.txt').write_bytes(b'delete')
            selected = root / 'distributed-files.txt'
            selected.write_text('a.txt\ndir/keep.txt\n')
            job = json.loads(run(native, '--atomic-scan', 'submit', source, destination, '--mode', 'sync',
                                 '--files-from', selected, '--coordinator', base))['job_id']
            with sqlite3.connect(db) as connection:
                header = json.loads(connection.execute('select plan from jobs where id=?', (job,)).fetchone()[0])
                assert header['filters']['files'] == ['a.txt', 'dir/keep.txt']
                keys = {json.loads(row[0])['object']['key'] for row in connection.execute('select body from tasks where job_id=?', (job,))}
                assert keys == {'a.txt', 'dir/keep.txt'}
            selected.write_text('other/b.txt\n')
            coord.terminate()
            coord.wait(timeout=10)
            processes.remove(coord)
            processes.append(coordinator())
            ready()
            for _ in range(2):
                processes.append(subprocess.Popen([native, 'worker', '--coordinator', base, '--transfers', '2'],
                                                  env=env, stdout=log, stderr=log))
            assert json.loads(run(native, 'status', job, '--wait', '--coordinator', base))['state'] == 'succeeded'
            assert (destination / 'a.txt').read_bytes() == data['a.txt']
            assert (destination / 'dir/keep.txt').read_bytes() == data['dir/keep.txt']
            assert not (destination / 'other').exists()
            assert (destination / 'extra.tmp').exists() and (destination / 'extra.txt').exists()
            passed.append('filtered manifest and rule contents survive restart, rule-file mutation, and two workers')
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
    print(json.dumps({'passed': [case.replace(str(root),'FIXTURE') for case in passed], 'reference': 'rclone v1.76.0',
                      'scope': 'selected native UTF-8 filter/glob, listing, sync and distributed submission behaviors'},
                     ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
