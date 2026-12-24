#!/usr/bin/env python3
"""Check peak simultaneous writes against the stream reserve before staging."""
from __future__ import annotations

import argparse
from contextlib import contextmanager
import json
import os
from pathlib import Path
import socket
import stat
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import stream_v3_storage as storage

PARALLEL_BYTES = storage.PARALLEL_BYTES
PARALLEL_FILES = storage.PARALLEL_FILES
ADMISSION_LOCK = "\0stream-v3-storage-admission"


def sample():
    installed = HERE / "dell-storage-target.json"
    cfg, version = storage.target(installed if installed.is_file() else
                                  HERE.parents[1] / "configs/observation/dell-storage-target.json")
    path = storage.RUN / "facts.json"
    if not storage.RUN.exists() and not installed.exists():
        # A checkout with an explicit local target can use a direct read before installation.
        return storage.collect(cfg, version)
    pub = storage.RUN / "verify.pub"
    for p in (storage.RUN, pub, path):
        st = p.lstat()
        storage.require(st.st_uid == 0 and not st.st_mode & 0o022 and not stat.S_ISLNK(st.st_mode), "untrusted_sample")
        if p != storage.RUN:
            storage.require(stat.S_ISREG(st.st_mode) and st.st_size <= 16384, "sample_file")
    row = verify_sample(pub.read_bytes(), path.read_bytes())
    storage.require(row["schema"] == storage.SCHEMA and row["source"] == storage.SOURCE and
                    row["release"] == version and row["target"] == cfg["node_uid_sha256"], "wrong_release")
    return row


def verify_sample(pub, raw):
    from cryptography.exceptions import InvalidSignature
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
    doc = json.loads(raw)
    key = Ed25519PublicKey.from_public_bytes(bytes.fromhex(pub.decode("ascii")))
    try:
        key.verify(bytes.fromhex(doc["signature"]), storage.DOMAIN + storage.encode(doc["facts"]))
    except InvalidSignature as error:
        raise ValueError("invalid_storage_signature") from error
    return doc["facts"]


def evaluate(facts, *, available, free_inodes, peak_bytes, peak_inodes, now, boot, uptime_ns):
    m = facts["metrics"]
    for n in (available, free_inodes, peak_bytes, peak_inodes, facts["sequence"], facts["observed_at"],
              *m.values()):
        storage.require(type(n) is int and 0 <= n < 2**63, "invalid_number")
    storage.require(facts["boot"] == boot and 0 <= uptime_ns - facts["sequence"] <= 120 * 10**9
                    and -2 <= now - facts["observed_at"] <= 120
                    and -2 <= now - m["sampled_at"] <= 120, "storage_stale")
    storage.require(m["parallel_bytes"] == PARALLEL_BYTES, "reserve_changed")
    storage.require(not (m["pressure"] or m["taint"]), "disk_pressure")
    storage.require(m["images_exact"] == m["images_required"] > 0 and not m["workload_drift"],
                    "recovery_images_unverified")
    storage.require(0 < m["eviction_bytes"] <= m["reclaim_bytes"] < m["reserve_bytes"] < m["capacity_bytes"]
                    and 0 < m["gc_safe_bytes"] <= m["gc_target_bytes"] < m["reserve_bytes"], "storage_thresholds")
    free = min(available, m["available_bytes"])
    reserve = m["reserve_bytes"]
    budget = free - reserve - PARALLEL_BYTES
    inode_budget = min(free_inodes, m["inodes_free"]) - (m["inodes"] + 19) // 20 - PARALLEL_FILES
    storage.require(budget >= peak_bytes, f"stream_reserve_exceeded budget={budget} peak={peak_bytes}")
    storage.require(inode_budget >= peak_inodes, f"inode_reserve_exceeded budget={inode_budget} peak={peak_inodes}")
    return dict(available_bytes=free, reserve_bytes=reserve, parallel_bytes=PARALLEL_BYTES,
                peak_bytes=peak_bytes, remaining_budget_bytes=budget - peak_bytes,
                remaining_inode_budget=inode_budget - peak_inodes)


def check(writes):
    """Sum (existing parent, peak bytes, peak inodes) by device, including aliases."""
    root = Path("/")
    volumes = {root.stat().st_dev: [root, 0, 0]}
    for path, size, count in writes:
        storage.require(type(size) is type(count) is int and 0 <= size < 2**63 and 0 <= count < 2**63, "invalid_plan")
        path = Path(path).resolve(strict=True)
        storage.require(path.is_dir(), "destination_parent")
        entry = volumes.setdefault(path.stat().st_dev, [path, 0, 0])
        entry[1] += size
        entry[2] += count
    facts = sample()
    for path, size, count in volumes.values():
        fs = os.statvfs(path)
        storage.require(not fs.f_flag & os.ST_RDONLY, "read_only")
        free = fs.f_bavail * fs.f_frsize
        if path == root:
            storage.require(facts["metrics"]["capacity_bytes"] == fs.f_blocks * fs.f_frsize and
                            facts["metrics"]["inodes"] == fs.f_files, "filesystem_changed")
            report = evaluate(facts, available=free, free_inodes=fs.f_favail, peak_bytes=size, peak_inodes=count,
                              now=time.time(), boot=storage.BOOT.read_text().strip(),
                              uptime_ns=time.clock_gettime_ns(time.CLOCK_BOOTTIME))
        else:
            storage.require(free >= size + PARALLEL_BYTES and fs.f_favail >= count + PARALLEL_FILES, "staging_volume_full")
    return report


@contextmanager
def admission(writes):
    # Serialize cooperating writers in the same network namespace for the entire copy.
    with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as lock:
        lock.bind(ADMISSION_LOCK)
        yield check(writes)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--peak-bytes", type=int, required=True)
    parser.add_argument("--peak-inodes", type=int, required=True)
    args = parser.parse_args()
    try:
        with admission([("/", args.peak_bytes, args.peak_inodes)]) as report:
            print(json.dumps({"admitted": True, **report}))
    except (ValueError, OSError, KeyError, TypeError, subprocess.SubprocessError) as error:
        print(json.dumps({"admitted": False, "reason": str(error) if isinstance(error, ValueError)
                          else type(error).__name__}))
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
