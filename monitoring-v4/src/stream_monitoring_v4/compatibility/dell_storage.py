#!/usr/bin/env python3
"""Verify signed storage facts over authenticated SSH and serve numeric gauges on loopback."""
from __future__ import annotations

import argparse
import json
import re
import subprocess
import time
from http.server import BaseHTTPRequestHandler, HTTPServer

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

PREFIX = "stream_v3_dell_storage_"
DOMAIN = b"stream-v3.storage-facts.v1\0"
TTL = 120
HELP = {
    "valid": "Whether the signed Dell sample is complete, fresh and matches the expected deployment.",
    "capacity_bytes": "Total bytes on the shared stream filesystem.",
    "available_bytes": "Minimum available bytes across nodefs, imagefs and local statvfs.",
    "reserve_bytes": "Minimum remaining space required by the release admission check.",
    "parallel_bytes": "Additional space allowed for concurrent writes during a release.",
    "gc_safe_bytes": "Minimum available bytes below the kubelet image GC usage trigger.",
    "gc_target_bytes": "Free space targeted by kubelet image garbage collection.",
    "eviction_bytes": "Largest hard eviction threshold on the shared filesystem.",
    "reclaim_bytes": "Hard eviction threshold including minimum reclaim.",
    "inodes": "Total inodes on the shared stream filesystem.",
    "inodes_free": "Minimum free inodes seen by the host and kubelet.",
    "pressure": "Whether kubelet reports DiskPressure.",
    "taint": "Whether the node has a disk pressure taint.",
    "shared_node": "Whether primary and standby depend on the single cluster node.",
    "images_required": "Number of distinct image configurations required for recovery.",
    "images_exact": "Number of matching image references, manifests and CRI image IDs.",
    "images_pinned": "Matching images protected in both containerd and CRI.",
    "workload_drift": "Whether a monitored workload is missing or its image references changed.",
    "sampled_at": "Oldest kubelet filesystem observation time in Unix seconds.",
    "backup_present": "Whether the standby Deployment exists.",
    "backup_desired": "Requested standby replicas.",
    "backup_ready": "Ready standby replicas for the current Deployment generation.",
}
FIELDS = set(HELP) - {"valid"}
COMMAND = ["/usr/bin/ssh", "-oBatchMode=yes", "-oStrictHostKeyChecking=yes", "-oUpdateHostKeys=no",
           "-oConnectTimeout=4", "-oClearAllForwardings=yes", "-oForwardAgent=no", "-T", "stream-runtime",
           "/usr/bin/head", "-q", "-c", "16385", "/run/stream-v3-storage/verify.pub",
           "/run/stream-v3-storage/facts.json"]


def pull():
    return subprocess.check_output(COMMAND, stdin=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=8)


def require(ok):
    if not ok:
        raise ValueError("invalid_storage_observation")


class Receiver:
    def __init__(self, release, target):
        self.release = release
        self.target = target
        self.last = None

    def validate(self, raw, now):
        require(len(raw) <= 16384)
        # Read the public key separately from the authenticated host, outside the envelope.
        pub, envelope = raw.splitlines()
        doc = json.loads(envelope)
        facts = doc["facts"]
        require(set(doc) == {"facts", "signature"} and set(facts) == {
            "source", "schema", "release", "target", "boot", "sequence", "observed_at", "metrics"})
        body = json.dumps(facts, allow_nan=False, sort_keys=True, separators=(",", ":")).encode()
        key = Ed25519PublicKey.from_public_bytes(bytes.fromhex(pub.decode("ascii")))
        key.verify(bytes.fromhex(doc["signature"]), DOMAIN + body)
        require(facts["source"] == "dell-stream-runtime" and facts["schema"] == "stream-v3.storage-facts.v1"
                and facts["release"] == self.release and facts["target"] == self.target)
        boot, seq, at = facts["boot"], facts["sequence"], facts["observed_at"]
        m = facts["metrics"]
        require(re.fullmatch(r"[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}", boot)
                and set(m) == FIELDS and all(type(v) is int and 0 <= v < 2**63 for v in (seq, at, *m.values())))
        require(seq > 0 and -2 <= now - at <= TTL and -2 <= now - m["sampled_at"] <= TTL
                and -2 <= at - m["sampled_at"] <= 60)
        require(0 < m["gc_safe_bytes"] <= m["gc_target_bytes"] < m["reserve_bytes"] < m["capacity_bytes"]
                and 0 < m["eviction_bytes"] <= m["reclaim_bytes"] < m["reserve_bytes"]
                and m["available_bytes"] <= m["capacity_bytes"] and m["inodes_free"] <= m["inodes"]
                and 0 < m["parallel_bytes"] < m["reserve_bytes"] and m["inodes"] > 0 and m["images_required"] > 0
                and m["images_pinned"] <= m["images_exact"] <= m["images_required"]
                and all(m[k] in (0, 1) for k in ("pressure", "taint", "shared_node", "workload_drift", "backup_present"))
                and (m["backup_present"] or m["workload_drift"] and m["backup_desired"] == m["backup_ready"] == 0))
        if self.last:
            previous_boot, previous_seq, previous_at, previous_raw = self.last
            # Identical reads keep their original timestamp. Reject older or replaced sequences.
            if boot == previous_boot:
                require((seq > previous_seq and at >= previous_at) or raw == previous_raw)
            else:
                require(at > previous_at)
        self.last = (boot, seq, at, raw)
        return m

    def metrics(self):
        try:
            raw = pull()
            values = self.validate(raw, time.time())
        except (OSError, ValueError, KeyError, TypeError, AttributeError, InvalidSignature,
                OverflowError, RecursionError, subprocess.SubprocessError):
            values = {}
        result = {"valid": int(bool(values)), **values}
        return "".join(f"# HELP {PREFIX}{name} {HELP[name]}\n# TYPE {PREFIX}{name} gauge\n"
                       f"{PREFIX}{name} {val}\n" for name, val in sorted(result.items())).encode()


def handler(receiver):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path != "/metrics":
                self.send_error(404)
                return
            raw = receiver.metrics()
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def log_message(self, *_):
            pass

    return Handler


class Server(HTTPServer):
    def get_request(self):
        sock, peer = super().get_request()
        sock.settimeout(3)
        return sock, peer


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--release", required=True)
    parser.add_argument("--target", required=True)
    parser.add_argument("--probe", action="store_true")
    args = parser.parse_args()
    require(all(re.fullmatch("[a-f0-9]{64}", s) for s in (args.release, args.target)))
    receiver = Receiver(args.release, args.target)
    if args.probe:
        print(json.dumps(receiver.validate(pull(), time.time())))
        return
    with Server(("127.0.0.1", 9131), handler(receiver)) as server:
        server.serve_forever()


if __name__ == "__main__":
    main()
