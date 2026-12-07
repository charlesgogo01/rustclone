#!/usr/bin/env python3
"""Process-level checks. Optional S3 suite requires moto[server] and boto3.

python scripts/e2e.py --binary target/debug/rustclone [--s3]
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import time
import urllib.error
import urllib.request


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_for(fn, seconds=30):
    deadline = time.monotonic() + seconds
    last = None
    while time.monotonic() < deadline:
        try:
            value = fn()
            if value:
                return value
        except (OSError, urllib.error.URLError) as error:
            last = error
        time.sleep(0.05)
    raise AssertionError(f"timed out: {last}")


def terminate(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", default="target/debug/rustclone")
    parser.add_argument("--s3", action="store_true")
    args = parser.parse_args()
    binary = str(Path(args.binary).resolve())
    results = []
    processes = []
    proxies = []
    releases = []
    with tempfile.TemporaryDirectory(prefix="rustclone-e2e-") as tmp:
        root = Path(tmp)
        env = dict(os.environ, RUSTCLONE_CLUSTER_TOKEN=secrets.token_hex(24))

        def run(*argv, expected=0):
            result = subprocess.run([binary, *map(str, argv)], env=env, capture_output=True, text=True, timeout=120)
            assert result.returncode == expected, (argv, result.returncode, result.stdout, result.stderr)
            return result.stdout

        src, dst = root / "source", root / "destination"
        src.mkdir()
        dst.mkdir()
        (src / "00-large.bin").write_bytes(bytes(range(251)) * 90000)
        (src / "空文件").write_bytes(b"")
        for i in range(20):
            (src / f"file-{i}.bin").write_bytes(secrets.token_bytes(200000))
        (dst / "extra").write_text("delete only after copy")
        absent = root / "dry-run-must-not-create"
        run("copy", src, absent, "--dry-run")
        assert not absent.exists()
        results.append("dry-run leaves destination absent")

        port = free_port()
        base = f"http://127.0.0.1:{port}"

        def api(path, body=None, token=True):
            headers = {"Content-Type": "application/json", "X-Rustclone-Protocol": "2"}
            if token:
                headers["Authorization"] = "Bearer " + env["RUSTCLONE_CLUSTER_TOKEN"]
            request = urllib.request.Request(base + path, data=None if body is None else json.dumps(body).encode(), headers=headers)
            with urllib.request.urlopen(request, timeout=5) as response:
                return json.load(response)

        log = (root / "cluster.log").open("w")

        def server(config_path=None):
            argv = [binary]
            if config_path:
                argv += ["--config", str(config_path)]
            argv += ["serve", "--listen", f"127.0.0.1:{port}", "--db", str(root / "queue.db"), "--lease-seconds", "2"]
            p = subprocess.Popen(argv, env=env, stdout=log, stderr=log)
            processes.append(p)
            def ready():
                try:
                    api("/v1/claim", {}, token=False)
                except urllib.error.HTTPError as e:
                    return e.code == 401
                return False
            wait_for(ready)
            return p

        try:
            coordinator = server()
            try:
                api("/v1/claim", {}, token=False)
                raise AssertionError("missing token accepted")
            except urllib.error.HTTPError as e:
                assert e.code == 401
            results.append("HTTP authentication enforced")
            try:
                request = urllib.request.Request(base + "/v1/claim",data=b"{}",headers={"Authorization":"Bearer " + env["RUSTCLONE_CLUSTER_TOKEN"],"Content-Type":"application/json"})
                urllib.request.urlopen(request,timeout=5)
                raise AssertionError("legacy worker protocol accepted")
            except urllib.error.HTTPError as e:
                assert e.code == 426
            results.append("old worker protocol rejected before assignment")
            job = api("/v1/jobs", {"source": str(src), "destination": str(dst), "mode": "sync"})["job_id"]
            old = api("/v1/claim", {})["lease"]
            assert old
            coordinator.kill()
            coordinator.wait()
            # Restart the actual coordinator process with its existing SQLite database.
            # The old lease must expire before a new worker can claim it.
            time.sleep(2.1)
            coordinator = server()
            try:
                api("/v1/finish", {"task_id": old["task_id"], "token": old["token"], "error": None})
                raise AssertionError("stale completion accepted")
            except urllib.error.HTTPError as e:
                assert e.code == 409
            results.append("coordinator crash recovery and stale-token rejection")

            for _ in range(2):
                p = subprocess.Popen([binary, "worker", "--coordinator", base, "--transfers", "2", "--idle-exit-seconds", "4"], env=env, stdout=log, stderr=log)
                processes.append(p)

            def completed():
                status = api(f"/v1/jobs/{job}")
                assert status["state"] != "failed", status
                return status if status["state"] == "succeeded" else None

            status = wait_for(completed, 90)
            assert status["done"] == 23  # 22 source objects plus one deletion
            for path in src.iterdir():
                assert hashlib.sha256(path.read_bytes()).digest() == hashlib.sha256((dst / path.name).read_bytes()).digest()
            assert not (dst / "extra").exists()
            run("check", src, dst)
            results.append("two independent worker processes, multipart, SHA-256 and sync delete-after")
            file_jobs=[]
            for name in ["renamed-a.bin","renamed-b.bin"]:
                target=root / "renamed-jobs" / name
                identifier=api("/v1/jobs",{"source":str(src / "file-0.bin"),"destination":str(target),"mode":"copyto"})["job_id"]
                file_jobs.append((identifier,target))
            def files_done():
                states=[api(f"/v1/jobs/{identifier}") for identifier,_ in file_jobs]
                assert all(s["state"]!="failed" for s in states),states
                return all(s["state"]=="succeeded" for s in states)
            wait_for(files_done,60)
            for _,target in file_jobs:
                assert target.read_bytes()==(src / "file-0.bin").read_bytes()
            results.append("distributed copyto preserves distinct target names in the same directory")

            # Kill a real worker while it owns a task, then let a replacement reclaim it.
            for p in processes[2:]:
                terminate(p)
            crash_dst = root / "worker-crash-destination"
            crash_job = api("/v1/jobs", {"source": str(src), "destination": str(crash_dst), "mode": "copy"})["job_id"]
            # Hold the first completion before it reaches the coordinator. Merely
            # polling "running" races with fast file completion before SIGKILL.
            finish_held = threading.Event()
            release_finish = threading.Event()
            releases.append(release_finish)
            class FinishGate(BaseHTTPRequestHandler):
                def log_message(self, *args):
                    pass
                def request(self):
                    body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
                    if self.path == "/v1/finish":
                        finish_held.set()
                        release_finish.wait(timeout=30)
                        self.send_response(503)
                        self.send_header("Content-Length", "0")
                        self.end_headers()
                        return
                    request = urllib.request.Request(base + self.path, data=body if self.command == "POST" else None,
                        method=self.command, headers={k:v for k,v in self.headers.items() if k.lower() not in ("host", "content-length", "connection")})
                    try:
                        response = urllib.request.urlopen(request, timeout=10)
                    except urllib.error.HTTPError as error:
                        response = error
                    data = response.read()
                    self.send_response(response.status)
                    self.send_header("Content-Length", str(len(data)))
                    self.end_headers()
                    try:
                        self.wfile.write(data)
                    except (BrokenPipeError, ConnectionResetError):
                        pass
                do_GET = do_POST = request
            gate = ThreadingHTTPServer(("127.0.0.1", free_port()), FinishGate)
            proxies.append(gate)
            threading.Thread(target=gate.serve_forever, daemon=True).start()
            doomed = subprocess.Popen([binary, "worker", "--coordinator", f"http://127.0.0.1:{gate.server_port}", "--transfers", "1"], env=env, stdout=log, stderr=log)
            processes.append(doomed)
            assert finish_held.wait(timeout=30), "worker never reached the controlled completion gate"
            doomed.kill()
            doomed.wait()
            release_finish.set()
            replacement = subprocess.Popen([binary, "worker", "--coordinator", base, "--transfers", "2", "--idle-exit-seconds", "4"], env=env, stdout=log, stderr=log)
            processes.append(replacement)
            def recovered():
                status = api(f"/v1/jobs/{crash_job}")
                assert status["state"] != "failed", status
                return status["state"] == "succeeded"
            wait_for(recovered, 90)
            run("check", src, crash_dst)
            import sqlite3
            with sqlite3.connect(root / "queue.db") as db:
                assert db.execute("SELECT MAX(attempts) FROM tasks WHERE job_id=?", (crash_job,)).fetchone()[0] >= 2
            results.append("real worker killed before completion acknowledgement and unfinished lease reclaimed")

            # Compatibility must preserve exit status and flags, including rclone-specific ones.
            if shutil.which("rclone") and subprocess.run(["rclone", "version"], capture_output=True).returncode == 0:
                output = run("compat", "lsjson", src, "--recursive", "--files-only")
                assert len(json.loads(output)) == 22
                rclone_config = root / "rclone.conf"
                rclone_config.write_text("[disk]\ntype = local\n")
                # Upstream global flags before the command must pass unchanged too.
                output = run("compat", "--config", rclone_config, "lsjson", f"disk:{src}", "--recursive", "--files-only")
                assert len(json.loads(output)) == 22
                mismatch = subprocess.run([binary, "compat", "lsf", str(root / "nonexistent")], env=env, capture_output=True)
                assert mismatch.returncode != 0
                results.append("upstream compatibility argument and failure-status passthrough")
                for p in processes:
                    terminate(p)
                bridge_config = root / "bridge.toml"
                bridge_dst = root / "bridge-destination"
                bridge_config.write_text(f'rclone_config={json.dumps(str(rclone_config))}\n[bridges.legacy]\npath={json.dumps("disk:" + str(bridge_dst))}\n')
                coordinator = server(bridge_config)
                bridge_job = api("/v1/jobs", {"source": str(src), "destination": "legacy:", "mode": "copy"})["job_id"]
                for _ in range(2):
                    p = subprocess.Popen([binary, "--config", str(bridge_config), "worker", "--coordinator", base, "--transfers", "2", "--idle-exit-seconds", "4"], env=env, stdout=log, stderr=log)
                    processes.append(p)
                def bridge_done():
                    status = api(f"/v1/jobs/{bridge_job}")
                    assert status["state"] != "failed", status
                    return status["state"] == "succeeded"
                wait_for(bridge_done, 90)
                run("--config", bridge_config, "check", src, "legacy:")
                results.append("two worker processes executing bridged Rclone backend tasks")
                for p in processes:
                    if p is not coordinator:
                        terminate(p)
                cancelled_job = api("/v1/jobs", {"source": str(src), "destination": str(root / "cancelled-target"), "mode": "copy"})["job_id"]
                cancelled_lease = api("/v1/claim", {})["lease"]
                assert cancelled_lease
                try:
                    api(f"/v1/jobs/{cancelled_job}/cancel", {"workers_stopped": False})
                    raise AssertionError("unsafe reservation release accepted")
                except urllib.error.HTTPError as e:
                    assert e.code == 400
                run("cancel", cancelled_job, "--workers-stopped", "--coordinator", base)
                assert api(f"/v1/jobs/{cancelled_job}")["state"] == "cancelled"
                run("status", cancelled_job, "--coordinator", base, expected=1)
                try:
                    api("/v1/finish", {"task_id": cancelled_lease["task_id"], "token": cancelled_lease["token"], "error": None})
                    raise AssertionError("cancelled lease accepted")
                except urllib.error.HTTPError as e:
                    assert e.code == 409
                assert api("/v1/claim", {})["lease"] is None
                results.append("cancel command releases reservation and invalidates outstanding leases")

            if args.s3:
                import boto3
                s3_port = free_port()
                endpoint = f"http://127.0.0.1:{s3_port}"
                s3_log = (root / "s3.log").open("w")
                moto = subprocess.Popen([sys.executable, "-m", "moto.server", "-H", "127.0.0.1", "-p", str(s3_port)], stdout=s3_log, stderr=s3_log)
                processes.append(moto)
                wait_for(lambda: urllib.request.urlopen(endpoint, timeout=2).status == 200)
                s3 = boto3.client("s3", endpoint_url=endpoint, region_name="us-east-1", aws_access_key_id="testing", aws_secret_access_key="testing")
                s3.create_bucket(Bucket="rustclone-test")
                env.update(AWS_ACCESS_KEY_ID="testing", AWS_SECRET_ACCESS_KEY="testing")
                config = root / "s3.toml"
                config.write_text(f'[remotes.s3]\nkind="s3"\nbucket="rustclone-test"\nregion="us-east-1"\nendpoint="{endpoint}"\nallow_http=true\n')
                run("--config", config, "copy", src, "s3:one")
                run("--config", config, "check", src, "s3:one")
                run("--config", config, "copy", "s3:one", "s3:two")
                run("--config", config, "check", "s3:one", "s3:two")
                run("--config", config, "copy", "s3:two", root / "roundtrip")
                run("check", src, root / "roundtrip")
                s3.put_object(Bucket="rustclone-test", Key="two/extra", Body=b"stale")
                s3.put_object(Bucket="rustclone-test", Key="unrelated", Body=b"must survive prefix sync")
                run("--config", config, "sync", src, "s3:two")
                assert s3.get_object(Bucket="rustclone-test", Key="unrelated")["Body"].read() == b"must survive prefix sync"
                run("--config", config, "check", src, "s3:two")
                results.append("S3 mock roundtrip, remote-to-remote multipart, checksums and prefix-safe sync")
                run("--config", config, "copyto", "s3:one/file-0.bin", "s3:renamed/another-name.bin")
                content=subprocess.check_output([binary,"--config",str(config),"cat","s3:renamed/another-name.bin","--offset","-8","--count","4"],env=env,timeout=30)
                assert content==(src / "file-0.bin").read_bytes()[-8:-4]
                run("--config",config,"copy","s3:renamed/another-name.bin",root / "single-s3-download")
                assert (root / "single-s3-download/another-name.bin").read_bytes()==(src / "file-0.bin").read_bytes()
                assert json.loads(run("--config",config,"size","s3:renamed/another-name.bin","--json"))["count"]==1
                assert json.loads(run("--config",config,"lsjson","s3:renamed/another-name.bin","--stat"))["Name"]=="another-name.bin"
                results.append("native S3 single-object copyto, byte ranges, stat and size")
                s3.put_object(Bucket="rustclone-test",Key="listing-collision/name",Body=b"file")
                s3.put_object(Bucket="rustclone-test",Key="listing-collision/name/child",Body=b"nested")
                collision=json.loads(run("--config",config,"lsjson","s3:listing-collision/"))
                assert {(x["Path"],x["IsDir"]) for x in collision}=={("name",False),("name",True)}
                results.append("flat S3 namespace retains same-name object and virtual directory")
                from concurrent.futures import ThreadPoolExecutor
                with ThreadPoolExecutor(max_workers=12) as pool:
                    list(pool.map(lambda i: s3.put_object(Bucket="rustclone-test", Key=f"paging/{i:04d}", Body=b"x"), range(1005)))
                assert len(json.loads(run("--config", config, "list", "s3:paging"))) == 1005
                results.append("S3 listing paginates beyond 1000 objects")
                for key in ['pick/a.txt','pick/b.tmp','pick/sub/c.txt','filtered/extra.tmp','filtered/extra.txt']:
                    s3.put_object(Bucket='rustclone-test',Key=key,Body=key.encode())
                run('--config',config,'sync','s3:pick/','s3:filtered/','--include','*.txt')
                keys={v['Key'] for v in s3.list_objects_v2(Bucket='rustclone-test',Prefix='filtered/').get('Contents',[])}
                assert keys=={'filtered/a.txt','filtered/sub/c.txt','filtered/extra.tmp'},keys
                selected=json.loads(run('--config',config,'lsjson','s3:pick/','--recursive','--files-only','--include','*.txt'))
                assert {v['Path'] for v in selected}=={'a.txt','sub/c.txt'}
                run('--config',config,'sync','s3:pick/','s3:filtered/','--include','*.txt','--delete-excluded')
                keys={v['Key'] for v in s3.list_objects_v2(Bucket='rustclone-test',Prefix='filtered/').get('Contents',[])}
                assert keys=={'filtered/a.txt','filtered/sub/c.txt'},keys
                results.append('native S3 filtering, protected excluded destinations, and explicit delete-excluded')
                if 'bridge_config' in locals():
                    mixed = root / "mixed.toml"
                    mixed.write_text(bridge_config.read_text() + "\n" + config.read_text())
                    run("--config", mixed, "copy", "s3:one", "legacy:from-s3")
                    run("--config", mixed, "check", "s3:one", "legacy:from-s3")
                    results.append("native S3 configuration interoperates with a bridged Rclone backend")
                s3.put_bucket_versioning(Bucket="rustclone-test",VersioningConfiguration={"Status":"Enabled"})
                s3.put_object(Bucket="rustclone-test",Key="versioned/file.bin",Body=b"versioned content")
                run("--config",config,"copy","s3:versioned/",root / "versioned-download")
                assert (root / "versioned-download/file.bin").read_bytes()==b"versioned content"
                assert subprocess.check_output([binary,"--config",str(config),"cat","s3:versioned/file.bin"],env=env,timeout=30)==b"versioned content"
                results.append("versioned S3 bucket listing and exact-file reads tolerate listing without version IDs")
        finally:
            for release in releases:
                release.set()
            for p in reversed(processes):
                terminate(p)
            for proxy in proxies:
                proxy.shutdown()
                proxy.server_close()
            log.close()
    print(json.dumps({"passed": results, "real_tos": "not run: requires actual endpoint and credentials"}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
