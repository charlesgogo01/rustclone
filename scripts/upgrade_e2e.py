#!/usr/bin/env python3
"""Verify a real previous binary's queue and Worker survive coordinator upgrade."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.request


def stop(p):
    if p.poll() is None:
        p.terminate()
        try:p.wait(timeout=5)
        except subprocess.TimeoutExpired:p.kill();p.wait()


from comparison_e2e import wait_scanned

def main():
    parser=argparse.ArgumentParser();parser.add_argument('--binary',required=True);parser.add_argument('--previous-binary',required=True);args=parser.parse_args()
    current=Path(args.binary).resolve();previous=Path(args.previous_binary).resolve()
    assert current!=previous
    version=subprocess.check_output([str(previous),'--version'],text=True).strip();assert version=='rustclone 0.7.0',version
    current_version=subprocess.check_output([str(current),'--version'],text=True).strip()
    processes=[];passed=[]
    with tempfile.TemporaryDirectory(prefix='rustclone-upgrade-') as temporary:
        root=Path(temporary);source=root/'source';source.mkdir();content={'a':b'original','large':bytes(range(251))*45000}
        for key,data in content.items():(source/key).write_bytes(data)
        env={k:v for k,v in os.environ.items() if not k.startswith('RCLONE_')};env.update(RUSTCLONE_CLUSTER_TOKEN='upgrade-fixture-cluster-token',RUSTCLONE_RCLONE_BIN=str(root/'must-not-run-rclone'))
        with socket.socket() as s:s.bind(('127.0.0.1',0));port=s.getsockname()[1]
        base=f'http://127.0.0.1:{port}';log=(root/'processes.log').open('w')
        def run(binary,*argv):
            p=subprocess.run([str(binary),*map(str,argv)],env=env,capture_output=True,timeout=120);assert p.returncode==0,(argv,p.stderr.decode(errors='replace'),(root/'processes.log').read_text());return p.stdout
        def status(job):
            req=urllib.request.Request(base+'/v1/jobs/'+job,headers={'Authorization':'Bearer '+env['RUSTCLONE_CLUSTER_TOKEN']})
            with urllib.request.urlopen(req,timeout=5) as response:return json.load(response)
        def server(binary):
            p=subprocess.Popen([str(binary),'serve','--listen',f'127.0.0.1:{port}','--db',str(root/'queue.db')],env=env,stdout=log,stderr=log);processes.append(p)
            deadline=time.monotonic()+20
            while True:
                try:
                    request=urllib.request.Request(base+'/v1/capabilities',headers={'Authorization':'Bearer '+env['RUSTCLONE_CLUSTER_TOKEN']})
                    with urllib.request.urlopen(request,timeout=.3):return p
                except OSError:
                    assert p.poll() is None and time.monotonic()<deadline,'coordinator readiness';time.sleep(.05)
        def worker(binary):
            p=subprocess.Popen([str(binary),'worker','--coordinator',base,'--transfers','2'],env=env,stdout=log,stderr=log);processes.append(p);return p
        try:
            coordinator=server(previous)
            job=json.loads(run(previous,'submit',source,root/'copied','--coordinator',base))['job_id']
            assert status(job)['pending']==len(content)
            stop(coordinator);coordinator=server(current)
            old_worker=worker(previous)
            result=json.loads(run(current,'status',job,'--wait','--coordinator',base));assert result['state']=='succeeded' and result['done']==len(content)
            for key,data in content.items():assert (root/'copied'/key).read_bytes()==data
            stop(old_worker)
            passed.append('actual v0.7 SQLite queue migrates with pending tasks intact; actual v0.7 Worker completes ordinary copies on upgraded coordinator')
            move=json.loads(run(current,'submit',source,root/'moved','--mode','move','--coordinator',base))['job_id']
            wait_scanned(lambda _: status(move),move)
            old_worker=worker(previous);deadline=time.monotonic()+1.2
            while time.monotonic()<deadline:
                assert old_worker.poll() is None
                value=status(move);assert value['pending']==len(content) and value['running']==0 and value['done']==0
                time.sleep(.1)
            stop(old_worker)
            assert not (root/'moved').exists() and all((source/key).exists() for key in content)
            passed.append('actual v0.7 Worker cannot claim either phase of a current receipt-backed move task')
            new_worker=worker(current);result=json.loads(run(current,'status',move,'--wait','--coordinator',base));assert result['state']=='succeeded' and result['done']==2*len(content)
            for key,data in content.items():assert not (source/key).exists() and (root/'moved'/key).read_bytes()==data
            stop(new_worker)
            passed.append('upgraded Worker finishes receipt-backed move in the migrated database')
        finally:
            for p in reversed(processes):stop(p)
            log.close()
    print(json.dumps({'passed':passed,'previous_binary_version':version,'current_binary_version':current_version,'previous_binary_sha256':hashlib.sha256(previous.read_bytes()).hexdigest(),'scope':'actual prior and current binaries with versions/hashes recorded, old SQLite schema, legacy worker protocol 2 and current worker protocol 3, independent processes on one physical machine'},indent=2))


if __name__=='__main__':main()
