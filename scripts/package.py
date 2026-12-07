#!/usr/bin/env python3
"""Package the verified release, Rust source, and downloaded upstream source."""
import argparse
import hashlib
import json
from pathlib import Path
import tomllib
import zipfile


def main():
    project = Path(__file__).resolve().parents[1]
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, default=project.parent / "rustclone-delivery.zip")
    parser.add_argument("--upstream", type=Path, default=project.parent / "rclone-upstream")
    args = parser.parse_args()
    report = json.loads((project / "VALIDATION.json").read_text())
    version = tomllib.loads((project / "Cargo.toml").read_text())["package"]["version"]
    assert report["project_version"] == version, "validation report has a stale version"
    binary = project / report["release_binary"]["path"]
    assert hashlib.sha256(binary.read_bytes()).hexdigest() == report["release_binary"]["sha256"], "release binary changed since validation"
    assert (args.upstream / "SOURCE.json").is_file(), "missing upstream provenance"
    entries = []
    for directory in [project, args.upstream.resolve()]:
        for path in sorted(directory.rglob("*")):
            relative = path.relative_to(directory)
            if path.is_file() and not set(relative.parts) & {".git", "target", "__pycache__"}:
                entries.append((path, Path(directory.name) / relative))
    overview = project.parent / "README.md"
    if overview.exists():
        entries.append((overview, Path("README.md")))
    with zipfile.ZipFile(args.output, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=6) as archive:
        for path, relative in entries:
            archive.write(path, relative)
    with zipfile.ZipFile(args.output) as archive:
        assert archive.testzip() is None
    digest = hashlib.sha256(args.output.read_bytes()).hexdigest()
    args.output.with_name("SHA256SUMS").write_text(f"{digest}  {args.output.name}\n")
    print(json.dumps({"version": version, "archive": str(args.output), "files": len(entries), "bytes": args.output.stat().st_size, "sha256": digest}, indent=2))


if __name__ == "__main__":
    main()
