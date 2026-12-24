#!/usr/bin/env python3
"""Stage a verified co-tenant release under the shared disk guard without selecting it."""
from __future__ import annotations

import argparse
import ctypes
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys
import tempfile

SHARED = {".venv", ".venv-grpc", "state", "assets"}


def require(value, reason):
    if not value:
        raise ValueError(reason)


def inventory(root, manifest):
    require(root.is_dir() and not root.is_symlink(), "candidate_root")
    require(isinstance(manifest, dict) and "config.toml" in manifest, "manifest")
    entries, dirs = [], set()
    for name, expected in manifest.items():
        rel = Path(name)
        require(rel.parts and not rel.is_absolute() and ".." not in rel.parts and str(rel) == name
                and rel.parts[0] not in SHARED | {".runtime", ".env", ".git"}
                and re.fullmatch("[a-f0-9]{64}", expected), "manifest_entry")
        src = root / rel
        s = src.lstat()
        require(stat.S_ISREG(s.st_mode) and src.resolve(strict=True) == src and
                s.st_uid == os.getuid() and not s.st_mode & 0o7002, "candidate_file")
        if name == "config.toml":
            require(stat.S_IMODE(s.st_mode) == 0o600, "config_mode")
        entries.append((rel, s.st_size, stat.S_IMODE(s.st_mode), expected))
        dirs.update(rel.parents)
    return entries, dirs


def rename_new(src, dst):
    # Linux RENAME_NOREPLACE also refuses to replace an empty directory.
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.renameat2(-100, os.fsencode(src), -100, os.fsencode(dst), 1) != 0:
        err = ctypes.get_errno()
        raise OSError(err, os.strerror(err))


def stage(source, manifest, name, *, guard, releases, shared, work_bytes, install):
    require(re.fullmatch(r"[0-9]{8}-[a-z0-9][-a-z0-9]{0,95}", name), "release_name")
    require(not releases.is_symlink() and releases.resolve(strict=True) == releases, "release_directory")
    require(type(work_bytes) is int and work_bytes >= 0, "work_bytes")
    dst = releases / name
    require(not os.path.lexists(dst), "release_exists")
    entries, dirs = inventory(source, manifest)
    block = os.statvfs(releases).f_frsize
    count = len(entries) + len(dirs) + len(SHARED)
    # Include block rounding, directories and the simultaneous working copy.
    size = sum((n + block - 1) // block * block for _, n, _, _ in entries) + count * block
    writes = [(releases, size, count), (Path("/"), max(size, work_bytes), count)]
    links = {item: (shared / item).resolve(strict=True) for item in SHARED}
    require(all(p.is_dir() for p in links.values()), "shared_directory")
    with guard.admission(writes) as checked:
        result = dict(checked, files=len(entries), release_bytes=size, work_bytes=max(size, work_bytes),
                      staged=False, selected=False)
        if not install:
            return result
        tmp = Path(tempfile.mkdtemp(prefix=".staging-", dir=releases))
        try:
            for rel, length, mode, expected in entries:
                out = tmp / rel
                out.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
                with (source / rel).open("rb") as inp, out.open("xb") as target:
                    remaining = length
                    while remaining:
                        chunk = inp.read(min(remaining, 1024**2))
                        require(chunk, "source_shrank")
                        remaining -= target.write(chunk)
                    require(not inp.read(1), "source_grew")
                out.chmod(mode)
                with out.open("rb") as inp:
                    require(hashlib.file_digest(inp, "sha256").hexdigest() == expected, "digest_mismatch")
            for item, path in links.items():
                (tmp / item).symlink_to(path, target_is_directory=True)
            guard.check([writes[1]])
            rename_new(tmp, dst)
        except BaseException:
            if tmp.is_dir():
                shutil.rmtree(tmp)
            raise
        return {**result, "staged": True}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True, help="verified release candidate")
    parser.add_argument("--manifest", type=Path, required=True, help="JSON mapping relative paths to SHA-256")
    parser.add_argument("--release", required=True)
    parser.add_argument("--releases", type=Path, required=True, help="existing absolute release directory")
    parser.add_argument("--shared", type=Path, required=True, help="parent of the shared directories")
    parser.add_argument("--work-bytes", required=True, type=int, help="peak additional working bytes on the root device")
    parser.add_argument("--stage", action="store_true", help="stage a new directory after admission (default is a dry run)")
    args = parser.parse_args(argv)
    try:
        require(os.geteuid() != 0, "nonroot_required")
        deployed = Path("/opt/stream-v3-storage/current")
        guard_root = deployed if os.path.lexists(deployed) else Path(__file__).resolve().parent
        sys.path.insert(0, str(guard_root.resolve(strict=True)))
        import stream_v3_storage_guard as guard
        result = stage(args.source.resolve(strict=True), json.loads(args.manifest.read_bytes()), args.release,
                       guard=guard, releases=args.releases, shared=args.shared,
                       work_bytes=args.work_bytes, install=args.stage)
    except (ValueError, OSError, ImportError, KeyError, TypeError, subprocess.SubprocessError) as error:
        # Keep command arguments and configuration contents out of diagnostics.
        reason = type(error).__name__
        if isinstance(error, ValueError) and re.fullmatch(r"[a-z_]+(?: budget=-?\d+ peak=\d+)?", str(error)):
            reason = str(error)
        print(json.dumps(dict(admitted=False, reason=reason, selected=False)))
        return 1
    print(json.dumps({"admitted": True, **result}, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
