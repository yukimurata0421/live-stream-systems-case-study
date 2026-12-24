#!/usr/bin/env python3
"""Collect nodefs, imagefs and recovery facts. Monitoring v4 decides when to notify."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import struct
import subprocess
import time
from datetime import datetime

SCHEMA = "stream-v3.storage-facts.v1"
SOURCE = "dell-stream-runtime"
RUN = Path("/run/stream-v3-storage")
BOOT = Path("/proc/sys/kernel/random/boot_id")
K3S = "/usr/local/bin/k3s"
PIN = "io.cri-containerd.pinned=pinned"
DOMAIN = b"stream-v3.storage-facts.v1\0"
PARALLEL_BYTES = 2 * 1024**3
PARALLEL_FILES = 8192


def encode(value):
    return json.dumps(value, allow_nan=False, sort_keys=True, separators=(",", ":")).encode()


def sha(data):
    return hashlib.sha256(data).hexdigest()


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def target(path):
    raw = path.read_bytes()
    cfg = json.loads(raw)
    require(cfg["schema"] == "stream-v3.storage-target.v1" and
            re.fullmatch("[0-9a-f]{64}", cfg["node_uid_sha256"]), "target")
    refs = {ref for containers in cfg["workloads"].values() for ref in containers.values()}
    images = cfg["images"]
    require(images and set(images) == {r for r in refs if not r.startswith("sha256:")}, "references")
    ids = {row["config"] for row in images.values()}
    require(len(ids) == len(images) and all(r in images or r in ids for r in refs), "image_ids")
    for ref, row in images.items():
        require(re.fullmatch(r"(docker.io/library/)?stream-v3[-a-z0-9]*(:[-a-z0-9.]+|@sha256:[0-9a-f]{64})", ref)
                and all(re.fullmatch("sha256:[0-9a-f]{64}", row[k]) for k in ("config", "manifest"))
                and ("@" not in ref or ref.endswith("@" + row["manifest"])), "image_reference")
    files = ("stream_v3_storage.py", "stream_v3_storage_guard.py", "stream_v3_recovery_images.py")
    hashes = {name: sha(Path(__file__).with_name(name).read_bytes()) for name in files}
    return cfg, sha(encode({**hashes, "dell-storage-target.json": sha(raw)}))


def k3s(*args):
    # The service uses fixed read commands. Manual probes require existing sudo access.
    prefix = [] if os.geteuid() == 0 else ["/usr/bin/sudo", "-n"]
    return subprocess.check_output([*prefix, K3S, *args], timeout=6, stderr=subprocess.DEVNULL)


def get(*args):
    return json.loads(k3s("kubectl", "get", *args))


def thresholds(config, capacity):
    def percent(n):
        return (n * capacity + 99) // 100

    def parse(key, fs):
        value = config[key][fs + ".available"]
        require(isinstance(value, str) and re.fullmatch("[0-9]{1,2}%", value), "eviction_threshold")
        return int(value[:-1])

    def quantity(value):
        # Kubelet stores this ratio as float32 and truncates the resulting byte quantity.
        ratio, = struct.unpack("f", struct.pack("f", value / 100))
        return int(capacity * ratio)

    high, low = (config["imageGC" + k + "ThresholdPercent"] for k in ("High", "Low"))
    require(type(low) is type(high) is int and 0 < low < high < 100, "image_gc")
    hard = {fs: parse("evictionHard", fs) for fs in ("imagefs", "nodefs")}
    minimum = {fs: parse("evictionMinimumReclaim", fs) for fs in hard}
    reclaim = max(hard[fs] + minimum[fs] for fs in hard)
    require(0 < max(hard.values()) <= reclaim < 100, "reclaim")
    # Usage is 100 - floor(100 * available / capacity). Stay one point below the trigger.
    return {"gc_safe_bytes": percent(101 - high), "gc_target_bytes": percent(100 - low),
            "eviction_bytes": quantity(max(hard.values())),
            "reclaim_bytes": max(quantity(hard[fs]) + quantity(minimum[fs]) for fs in hard),
            "reserve_bytes": percent(max(101 - low, reclaim + 1, 21))}


def filesystem(node, stats, config, boot, cfg, now):
    require(sha(node["metadata"]["uid"].encode()) == cfg["node_uid_sha256"]
            and node["status"]["nodeInfo"]["bootID"] == boot
            and node["metadata"]["name"] == stats["nodeName"], "wrong_node")
    disk, = [c for c in node["status"]["conditions"] if c["type"] == "DiskPressure"]
    heartbeat = datetime.fromisoformat(disk["lastHeartbeatTime"])
    require(disk["status"] in ("True", "False") and heartbeat.tzinfo is not None
            and -2 <= now - heartbeat.timestamp() <= 600, "unknown_pressure")
    views = [stats["fs"], stats["runtime"]["imageFs"]]
    fs = os.statvfs("/")
    paths = ("/", "/var/lib/kubelet", "/var/lib/rancher/k3s/agent/containerd")
    if os.geteuid() == 0:
        devices = {os.stat(p).st_dev for p in paths}
    else:
        devices = set(subprocess.check_output(["/usr/bin/sudo", "-n", "/usr/bin/stat", "-Lc", "%d", *paths],
                                               timeout=3).splitlines())
    require(len(devices) == 1, "layout_changed")
    capacity = fs.f_frsize * fs.f_blocks
    for v in views:
        require(v["capacityBytes"] == capacity and v["inodes"] == fs.f_files and
                0 <= v["availableBytes"] <= capacity and 0 <= v["inodesFree"] <= fs.f_files,
                "filesystem_identity")
    times = [datetime.fromisoformat(v["time"]) for v in views]
    require(all(t.tzinfo is not None and -2 <= now - t.timestamp() <= 60 for t in times), "stale_summary")
    return dict(capacity_bytes=capacity, available_bytes=min(fs.f_bavail * fs.f_frsize,
                *(v["availableBytes"] for v in views)), inodes=fs.f_files,
                inodes_free=min(fs.f_favail, *(v["inodesFree"] for v in views)),
                sampled_at=min(int(t.timestamp()) for t in times), pressure=int(disk["status"] == "True"),
                taint=int(any(t["key"] == "node.kubernetes.io/disk-pressure"
                              for t in node["spec"].get("taints", []))),
                **thresholds(config, capacity))


def workloads(items):
    result = {}
    for row in items:
        template = row["spec"].get("jobTemplate", row)["spec"]["template"]["spec"]
        result[row["metadata"]["name"]] = {c["name"]: c["image"] for c in
            template.get("initContainers", []) + template["containers"]}
    return result


def standby(items):
    # Only count Ready replicas for the requested generation. Media reception is separate.
    rows = [row for row in items if row["kind"] == "Deployment"
            and row["metadata"]["name"] == "stream-v3-youtube-backup"]
    if not rows:
        return {"backup_present": 0, "backup_desired": 0, "backup_ready": 0}
    row, = rows
    desired = row["spec"]["replicas"]
    status = row.get("status", {})
    ready = status.get("readyReplicas", 0) if status.get("observedGeneration") == row["metadata"]["generation"] else 0
    require(all(type(n) is int and n >= 0 for n in (desired, ready)), "backup_replicas")
    return {"backup_present": 1, "backup_desired": desired, "backup_ready": ready}


def image_inventory(cfg, listing, cri):
    manifests = {}
    for line in listing.splitlines()[1:]:
        columns = line.split()
        require(len(columns) >= 6, "ctr_output")
        manifests[columns[0]] = (columns[2], set(columns[-1].split(",")))
    results = {}
    for ref, expected in cfg["images"].items():
        name = ref if ref.startswith("docker.io/") else "docker.io/library/" + ref
        manifest, labels = manifests.get(name, (None, set()))
        matches = [i for i in cri if name in i["repoTags"] + i["repoDigests"]]
        exact = manifest == expected["manifest"] and len(matches) == 1 and matches[0]["id"] == expected["config"]
        results[name] = {"exact": exact, "pinned": exact and matches[0]["pinned"] is True and PIN in labels,
                         "labels": labels}
    return results


def inventory(cfg):
    listing = k3s("ctr", "-n", "k8s.io", "images", "ls").decode()
    cri = json.loads(k3s("crictl", "images", "-o", "json"))["images"]
    return image_inventory(cfg, listing, cri)


def collect(cfg, release):
    boot = BOOT.read_text().strip()
    start = time.time()
    node, = get("nodes", "-o", "json")["items"]
    prefix = "/api/v1/nodes/" + node["metadata"]["name"] + "/proxy/"
    config = get("--raw", prefix + "configz")["kubeletconfig"]
    items = get("deploy,cronjob", "-n", "stream-v3", "-o", "json")["items"]
    active = workloads(items)
    images = inventory(cfg)
    summary = get("--raw", prefix + "stats/summary")["node"]
    now = time.time()
    disk = filesystem(node, summary, config, boot, cfg, now)
    require(0 <= now - start < 35, "collection_time")
    expected = cfg["workloads"]
    return {"schema": SCHEMA, "source": SOURCE, "release": release, "target": cfg["node_uid_sha256"],
            "boot": boot, "sequence": time.clock_gettime_ns(time.CLOCK_BOOTTIME), "observed_at": int(now),
            "metrics": {**disk, **standby(items), "parallel_bytes": PARALLEL_BYTES, "images_required": len(images),
                        "images_exact": sum(r["exact"] for r in images.values()),
                        "images_pinned": sum(r["pinned"] for r in images.values()),
                        "workload_drift": int(any(active.get(k) != v for k, v in expected.items())),
                        # Both senders depend on the single node even while the backup is scaled to zero.
                        "shared_node": 1}}


def atomic(path, raw):
    tmp = path.with_suffix(".tmp")
    tmp.write_bytes(raw)
    os.replace(tmp, path)


def signed(facts, key):
    sig = key.sign(DOMAIN + encode(facts)).hex()
    return encode({"facts": facts, "signature": sig}) + b"\n"


def publish(cfg, release):
    # Keep the signing key in memory. The receiver reads the public key over authenticated SSH.
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
    key = Ed25519PrivateKey.generate()
    atomic(RUN / "verify.pub", key.public_key().public_bytes_raw().hex().encode() + b"\n")
    while True:
        start = time.monotonic()
        try:
            facts = collect(cfg, release)
            atomic(RUN / "facts.json", signed(facts, key))
        except (ValueError, OSError, KeyError, TypeError, subprocess.SubprocessError) as exc:
            # Leave the last good sample untouched so the receiver can detect stale data.
            print("storage_sample_failed", type(exc).__name__, flush=True)
        time.sleep(max(5, 45 - (time.monotonic() - start)))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["probe", "publish"])
    parser.add_argument("--target", type=Path, required=True)
    args = parser.parse_args()
    cfg, release = target(args.target)
    if args.mode == "probe":
        print(encode(collect(cfg, release)).decode())
    else:
        publish(cfg, release)


if __name__ == "__main__":
    main()
