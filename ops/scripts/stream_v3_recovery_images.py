#!/usr/bin/env python3
"""Plan recovery image protection. Applying pins requires the exact installed release."""
from __future__ import annotations

import argparse
import fcntl
import json
import os
from pathlib import Path
import stat
import sys
import time

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import stream_v3_storage as storage


def plan(cfg, release):
    facts = storage.collect(cfg, release)
    m = facts["metrics"]
    storage.require(not m["workload_drift"] and not m["pressure"] and not m["taint"] and
                    m["available_bytes"] > m["reserve_bytes"] and m["inodes_free"] * 20 > m["inodes"],
                    "node_or_workload_changed")
    rows = storage.inventory(cfg)
    for row in rows.values():
        storage.require(row["exact"] and "io.cri-containerd.image=managed" in row["labels"], "unverified_image")
        marks = {s for s in row["labels"] if s.startswith("io.cri-containerd.pinned=")}
        storage.require(marks == ({storage.PIN} if row["pinned"] else set()), "inconsistent_pin")
    return [name for name, row in rows.items() if not row["pinned"]]


def apply(cfg, release, names, journal):
    def log(name, outcome):
        journal.write(storage.encode(dict(image=name, at=int(time.time()), outcome=outcome, release=release)) + b"\n")
        journal.flush()
        os.fsync(journal.fileno())

    log(None, "BEGIN")
    for name in names:
        before = storage.inventory(cfg)[name]
        storage.require(before["exact"] and not before["pinned"] and
                        not any(s.startswith("io.cri-containerd.pinned=") for s in before["labels"]),
                        "image_changed")
        log(name, "REQUESTED")
        try:
            storage.k3s("ctr", "-n", "k8s.io", "images", "label", name, storage.PIN)
            # CRI updates asynchronously. Read both views without resending the label request.
            for delay in (0.1, 0.5, 1, 2):
                time.sleep(delay)
                after = storage.inventory(cfg)[name]
                storage.require(after["exact"], "image_changed")
                if after["pinned"] and after["labels"] == before["labels"] | {storage.PIN}:
                    break
            else:
                raise ValueError("pin_not_confirmed")
        except BaseException:
            log(name, "OUTCOME_UNKNOWN")
            raise
        log(name, "CONFIRMED")
    storage.require(not plan(cfg, release), "inventory_changed")
    log(None, "COMPLETE")


def protect(cfg, release, directory):
    # An interrupted operation blocks later writes, including those by newer releases.
    path = directory / "recovery-images.jsonl"
    fd = os.open(path, os.O_RDWR | os.O_APPEND | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    with os.fdopen(fd, "a+b") as journal:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        st = os.fstat(fd)
        storage.require(stat.S_ISREG(st.st_mode) and st.st_nlink == 1 and st.st_uid == os.geteuid()
                        and not st.st_mode & 0o077, "unsafe_journal")
        parent = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(parent)
        finally:
            os.close(parent)
        if st.st_size:
            journal.seek(max(0, st.st_size - 4096))
            last = journal.read()
            storage.require(last.endswith(b"\n") and json.loads(last.splitlines()[-1])["outcome"] == "COMPLETE",
                            "unresolved_previous_operation")
        names = plan(cfg, release)
        if names:
            apply(cfg, release, names, journal)
        return len(names)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pin-release", help="only pin verified images for this exact installed release")
    args = parser.parse_args()
    deployed = HERE / "dell-storage-target.json"
    cfg, release = storage.target(deployed if deployed.is_file() else
                                  HERE.parents[1] / "configs/observation/dell-storage-target.json")
    if args.pin_release is None:
        print(json.dumps({"release": release, "required": len(cfg["images"]), "would_pin": plan(cfg, release)}))
        return
    storage.require(os.geteuid() == 0 and HERE == Path("/opt/stream-v3-storage/releases") / release[:16]
                    and deployed.is_file() and release == args.pin_release, "not_installed_or_release_changed")
    directory = Path("/var/lib/stream-v3-storage")
    storage.require(directory.stat().st_uid == 0 and not directory.stat().st_mode & 0o077
                    and not directory.is_symlink(), "journal_directory")
    added = protect(cfg, release, directory)
    print(json.dumps({"pinned": len(cfg["images"]), "added": added}))


if __name__ == "__main__":
    main()
