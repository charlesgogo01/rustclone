#!/usr/bin/env python3
"""Compare selected native command behaviors with an actual Rclone executable.

This is a scoped differential suite, not proof of full Rclone compatibility.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", default="target/debug/rustclone")
    parser.add_argument("--rclone", default="rclone")
    args = parser.parse_args()
    native = str(Path(args.binary).resolve())
    reference = shutil.which(args.rclone) or args.rclone
    passed = []
    with tempfile.TemporaryDirectory(prefix="native-parity-") as temporary:
        root = Path(temporary)
        source = root / "source"
        source.mkdir()
        (source / "empty/deep").mkdir(parents=True)
        (source / "nested").mkdir()
        data = b"hello\x00world\xff\n"
        (source / "a.txt").write_bytes(data)
        (source / "nested/b.bin").write_bytes(bytes(range(256)) * 300)
        (source / "space [1] 中文").write_bytes(b"")
        env = dict(os.environ)
        # Native commands must still work if the compatibility executable is unusable.
        env["RUSTCLONE_RCLONE_BIN"] = str(root / "rclone-must-not-be-executed")

        def run(binary, *argv, success=True):
            result = subprocess.run([binary, *map(str, argv)], env=env, capture_output=True, timeout=60)
            if success:
                assert result.returncode == 0, (binary, argv, result.returncode, result.stderr.decode(errors="replace"))
            else:
                assert result.returncode != 0, (binary, argv)
            return result.stdout

        def same(*argv, lines=False):
            left, right = run(native, *argv), run(reference, *argv)
            if lines:
                left, right = sorted(left.splitlines()), sorted(right.splitlines())
            assert left == right, (argv, left, right)
            passed.append(" ".join(map(str, argv)).replace(str(source), "SOURCE"))

        same("ls", source, lines=True)
        for flags in [[], ["--recursive"], ["--files-only", "--recursive"], ["--dirs-only", "--recursive"], ["--format", "sp", "--recursive"], ["--format", "tsp", "--recursive"], ["--dir-slash=false"]]:
            same("lsf", source, *flags, lines=True)
        for flags in [[], ["--recursive"], ["--files-only", "--recursive"], ["--dirs-only", "--recursive"], ["--stat"]]:
            left = json.loads(run(native, "lsjson", source, *flags, "--no-modtime", "--no-mimetype"))
            right = json.loads(run(reference, "lsjson", source, *flags, "--no-modtime", "--no-mimetype"))
            fields = ("Path", "Name", "Size", "IsDir", "ModTime", "MimeType")
            normalized = lambda rows: sorted([tuple(row.get(key, "") if key=="MimeType" else row[key] for key in fields) for row in (rows if isinstance(rows, list) else [rows])])
            assert normalized(left) == normalized(right), (flags, left, right)
            passed.append("lsjson structural fields " + " ".join(flags))
        item = source / "a.txt"
        for flags in [[], ["--head", "5"], ["--tail", "5"], ["--offset", "-6", "--count", "3"], ["--count", "0"], ["--head", "0"], ["--offset", "1000"], ["--separator", "END"]]:
            same("cat", item, *flags)
        for command in ["md5sum", "sha1sum"]:
            same(command, source, "--download", lines=True)
        for algorithm in ["MD5", "SHA-1", "SHA-256"]:
            same("hashsum", algorithm, source, "--download", lines=True)
        left = json.loads(run(native, "size", source, "--json"))
        right = json.loads(run(reference, "size", source, "--json"))
        assert (left["count"], left["bytes"]) == (right["count"], right["bytes"])
        passed.append("size --json count/bytes")
        same("size",source)
        left = json.loads(run(native, "lsjson", item, "--stat", "--hash-type", "SHA-256"))
        right = json.loads(run(reference, "lsjson", item, "--stat", "--hash-type", "SHA-256"))
        assert left["Hashes"] == right["Hashes"] == {"sha256": hashlib.sha256(data).hexdigest()}
        passed.append("lsjson --stat --hash-type SHA-256")
        for path, flag in [(source,"--files-only"),(item,"--dirs-only")]:
            assert json.loads(run(native,"lsjson",path,"--stat",flag)) == json.loads(run(reference,"lsjson",path,"--stat",flag)) == None
        passed.append("lsjson stat filter exclusion returns JSON null")
        for binary, label in [(native, "native"), (reference, "reference")]:
            copied = root / (label + "-copy")
            renamed = root / (label + "-rename") / "different-name.bin"
            run(binary, "copy", item, copied)
            assert (copied / "a.txt").read_bytes() == data
            assert list(copied.iterdir()) == [copied / "a.txt"]
            (copied / "extra").write_text("keep")
            run(binary, "sync", item, copied)
            assert (copied / "extra").exists()
            run(binary, "check", item, copied)
            run(binary, "copyto", item, renamed)
            assert renamed.read_bytes() == data
            run(binary, "copyto", item, copied, success=False)
            run(binary, "copyto", source, root / (label + "-directory"))
            assert (root / (label + "-directory") / "nested/b.bin").read_bytes() == (source / "nested/b.bin").read_bytes()
        passed.append("copy/copyto/single-file sync and check behavior")
        dry = root / "dry-run-target"
        run(native, "copyto", item, dry / "new.bin", "--dry-run")
        assert not dry.exists()
        passed.append("copyto dry-run does not create parent directories")
    print(json.dumps({"passed": passed, "reference": subprocess.check_output([reference,"version"],text=True).splitlines()[0], "scope": "selected native local command behaviors; not full option/backend parity"}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
