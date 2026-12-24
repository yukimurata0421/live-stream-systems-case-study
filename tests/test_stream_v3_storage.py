"""Exercise capacity checks and image protection without cluster access."""
from __future__ import annotations

import copy
import json
from pathlib import Path
import subprocess
import sys

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "ops/scripts"))
import stream_v3_storage as source
import stream_v3_recovery_images as recovery
import stream_v3_storage_guard as guard
import v3_k3s_preflight as cli

CAPACITY = 500235124736
CONFIG = dict(imageGCHighThresholdPercent=85, imageGCLowThresholdPercent=80,
              evictionHard={"nodefs.available": "5%", "imagefs.available": "5%"},
              evictionMinimumReclaim={"nodefs.available": "10%", "imagefs.available": "10%"})

def synthetic_target():
    """Eight synthetic workloads use nine images, including shared config IDs."""
    images = {}
    workloads = {}
    for n in range(9):
        ref = f"stream-v3-example-{n}:demo"
        images[ref] = {"config": "sha256:" + source.sha(f"config-{n}".encode()),
                       "manifest": "sha256:" + source.sha(f"manifest-{n}".encode())}
        if n < 7:
            workloads[f"demo-{n}"] = {"main": ref}
    refs = list(images)
    workloads["demo-0"]["sidecar"] = refs[7]
    workloads["stream-v3-youtube-backup"] = {
        "stream-engine": refs[8], "auto-dj": images[refs[1]]["config"],
        "precipitation-fetcher": images[refs[2]]["config"],
    }
    return {"schema": "stream-v3.storage-target.v1", "node_uid_sha256": source.sha(b"example-node"),
            "workloads": workloads, "images": images}


def facts():
    return dict(boot="boot", sequence=1000, observed_at=500,
                metrics=dict(**source.thresholds(CONFIG, CAPACITY), capacity_bytes=CAPACITY,
                             available_bytes=147_000_000_000, sampled_at=490, inodes=31_064_064, inodes_free=28_000_000,
                             pressure=0, taint=0, images_required=9, images_exact=9, images_pinned=9,
                             workload_drift=0, parallel_bytes=source.PARALLEL_BYTES))


def evaluate(row, **kw):
    args = dict(available=148_000_000_000, free_inodes=28_000_000, peak_bytes=908*1024**2,
                peak_inodes=12000, now=505, boot="boot", uptime_ns=10000)
    return guard.evaluate(row, **{**args, **kw})


def test_kubelet_float32_eviction_and_integer_gc_boundary():
    limits = source.thresholds(CONFIG, CAPACITY)
    assert limits["eviction_bytes"] == 25_011_756_609
    assert limits["gc_safe_bytes"] == 80_037_619_958
    assert limits["reserve_bytes"] == 105_049_376_195
    safe = limits["gc_safe_bytes"]
    assert 100 - safe*100//CAPACITY == 84
    assert 100 - (safe - 1)*100//CAPACITY == 85
    assert source.thresholds(dict(CONFIG, imageGCLowThresholdPercent=73), CAPACITY)["reserve_bytes"] > limits["reserve_bytes"]


def test_local_release_check_rejects_modified_export():
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
    key = Ed25519PrivateKey.generate()
    pub = key.public_key().public_bytes_raw().hex().encode() + b"\n"
    original = source.signed(facts(), key)
    assert guard.verify_sample(pub, original) == facts()
    with pytest.raises(ValueError, match="invalid_storage_signature"):
        guard.verify_sample(pub, original.replace(b"147000000000", b"149000000000"))


@pytest.mark.parametrize("field", ["evictionHard", "evictionMinimumReclaim"])
def test_unknown_threshold_not_assumed_safe(field):
    cfg = copy.deepcopy(CONFIG)
    cfg[field]["nodefs.available"] = "2Gi"
    with pytest.raises(ValueError):
        source.thresholds(cfg, CAPACITY)


def test_incident_blocked_even_before_workspace_write_and_at_post_recovery_gc_margin():
    for available in (24_853_413_888, 24_853_413_888 + 908*1024**2, 81_820_000_000):
        with pytest.raises(ValueError, match="stream_reserve_exceeded"):
            evaluate(facts(), available=available)
    permitted = evaluate(facts(), available=146_570_000_000)
    assert permitted["peak_bytes"] == 952107008
    assert permitted["remaining_budget_bytes"] == 146_570_000_000 - 105_049_376_195 - 2**31 - 952107008


def test_actual_free_and_measured_free_use_minimum_and_reject_one_byte_over():
    row = facts()
    budget = row["metrics"]["available_bytes"] - row["metrics"]["reserve_bytes"] - source.PARALLEL_BYTES
    assert evaluate(row, peak_bytes=budget)["remaining_budget_bytes"] == 0
    with pytest.raises(ValueError, match="stream_reserve"):
        evaluate(row, peak_bytes=budget + 1)
    with pytest.raises(ValueError, match="stream_reserve"):
        evaluate(row, peak_bytes=budget, available=row["metrics"]["available_bytes"] - 1)


@pytest.mark.parametrize(("key", "value"), [
    ("pressure", 1), ("taint", 1), ("images_exact", 8), ("workload_drift", 1),
    ("sampled_at", 384), ("sampled_at", 508), ("inodes_free", 80), ("available_bytes", -1),
    ("parallel_bytes", 0), ("reserve_bytes", 24_000_000_000), ("gc_safe_bytes", True),
])
def test_rejected_metrics(key, value):
    row = facts()
    row["metrics"][key] = value
    with pytest.raises(ValueError):
        evaluate(row)


@pytest.mark.parametrize("overrides", [dict(boot="other"), dict(uptime_ns=1), dict(now=680),
                                       dict(peak_bytes=-1), dict(peak_inodes=-1), dict(peak_bytes=1.25)])
def test_identity_time_or_invalid_plans_rejected(overrides):
    with pytest.raises(ValueError):
        evaluate(facts(), **overrides)


def test_reservations_on_aliases_add_up_and_deployments_exclude_one_another(tmp_path, monkeypatch):
    monkeypatch.setattr(guard, "ADMISSION_LOCK", "\0storage-test-" + source.sha(bytes(tmp_path)))
    alias = tmp_path / "other"
    alias.symlink_to(tmp_path)
    class Vfs:
        f_flag = 0
        f_bavail = 147_000_000_000
        f_files = 31_064_064
        f_favail = 28_000_000
        f_frsize = 1
        f_blocks = CAPACITY
    row = facts()
    row.update(boot=source.BOOT.read_text().strip(), sequence=source.time.clock_gettime_ns(source.time.CLOCK_BOOTTIME),
               observed_at=int(source.time.time()))
    row["metrics"]["sampled_at"] = row["observed_at"]
    monkeypatch.setattr(guard, "sample", lambda: row)
    monkeypatch.setattr(guard.os, "statvfs", lambda p: Vfs)
    actual = Path.stat
    def stats(p, *args, **kwargs):
        if p == Path("/"):
            return actual(tmp_path)
        return actual(p, *args, **kwargs)
    monkeypatch.setattr(Path, "stat", stats)
    with guard.admission([(tmp_path, 100, 2), (alias, 500, 4)]) as result:
        assert result["peak_bytes"] == 600
        with pytest.raises(OSError):
            with guard.admission([]):
                pytest.fail("concurrent admission")
    with pytest.raises(ValueError, match="stream_reserve"):
        guard.check([(tmp_path, 30_000_000_000, 1), (alias, 20_000_000_000, 1)])


def test_target_covers_standby_raw_config_ids_and_reports(tmp_path):
    path = tmp_path / "target.json"
    path.write_bytes(source.encode(synthetic_target()))
    target, release = source.target(path)
    assert len(release) == 64 and len(target["images"]) == 9 and len(target["workloads"]) == 8
    backup = target["workloads"]["stream-v3-youtube-backup"]
    assert len(backup) == 3
    assert backup["stream-engine"] in target["images"]
    assert {backup["auto-dj"], backup["precipitation-fetcher"]} <= {v["config"] for v in target["images"].values()}


def test_standby_must_observe_current_generation_and_ready_count():
    row = {"kind": "Deployment", "metadata": {"name": "stream-v3-youtube-backup", "generation": 3},
           "spec": {"replicas": 1}, "status": {"observedGeneration": 2, "readyReplicas": 1}}
    assert source.standby([row]) == dict(backup_present=1, backup_desired=1, backup_ready=0)
    row["status"]["observedGeneration"] = 3
    assert source.standby([row])["backup_ready"] == 1
    row["spec"]["replicas"] = 0
    assert source.standby([row])["backup_desired"] == 0
    assert source.standby([])["backup_present"] == 0


def test_no_alias_or_tag_only_success():
    cfg = {"images": {"stream-v3:local": {"config": "sha256:c", "manifest": "sha256:m"}}}
    name = "docker.io/library/stream-v3:local"
    cli = "REF TYPE DIGEST SIZE UNIT PLATFORMS LABELS\n" + name + " type sha256:m 20 MiB linux " + source.PIN
    cri = dict(id="sha256:c", repoTags=[name], repoDigests=[], pinned=True)
    def status(text=cli, rows=None):
        return source.image_inventory(cfg, text, [cri] if rows is None else rows)[name]
    assert status()["exact"] and status()["pinned"]
    assert not status(cli.replace("sha256:m", "sha256:other"))["exact"]
    assert not status(rows=[cri, cri])["exact"]
    assert not status(rows=[dict(cri, repoTags=["other"])])["exact"]
    assert not status(rows=[dict(cri, id="sha256:other")])["exact"]
    assert not status(rows=[dict(cri, pinned=False)])["pinned"]
    assert not status(cli.replace(source.PIN, "-"))["pinned"]


def test_label_failure_unknown_never_retried(tmp_path, monkeypatch):
    writes = []
    def fail(*args):
        writes.append(args)
        raise subprocess.TimeoutExpired("label", 6)
    monkeypatch.setattr(source, "inventory", lambda cfg: {"x": dict(exact=True, pinned=False, labels=set())})
    monkeypatch.setattr(source, "k3s", fail)
    path = tmp_path / "journal"
    with path.open("xb") as journal, pytest.raises(subprocess.TimeoutExpired):
        recovery.apply({}, "version", ["x", "y"], journal)
    assert len(writes) == 1 and writes[0][-2:] == ("x", source.PIN)
    assert [json.loads(line)["outcome"] for line in path.read_text().splitlines()] == ["BEGIN", "REQUESTED", "OUTCOME_UNKNOWN"]


def test_successful_label_requires_both_views_and_no_duplicate(tmp_path, monkeypatch):
    state = {"active": False, "reads": 0}
    def write(*args):
        assert args == ("ctr", "-n", "k8s.io", "images", "label", "x", source.PIN)
        assert not state["active"]
        state["active"] = True
    def inventory(_):
        labels = {"io.cri-containerd.image=managed"}
        if state["active"]:
            labels.add(source.PIN)
            state["reads"] += 1
        return {"x": dict(exact=True, pinned=state["reads"] >= 2, labels=labels)}
    monkeypatch.setattr(source, "collect", lambda cfg, release: facts())
    monkeypatch.setattr(source, "k3s", write)
    monkeypatch.setattr(source, "inventory", inventory)
    monkeypatch.setattr(recovery.time, "sleep", lambda x: None)
    assert recovery.plan({}, "version") == ["x"]
    path = tmp_path / "journal"
    with path.open("xb") as journal:
        recovery.apply({}, "version", ["x"], journal)
    assert recovery.plan({}, "version") == []
    assert [json.loads(line)["outcome"] for line in path.read_text().splitlines()] == ["BEGIN", "REQUESTED", "CONFIRMED", "COMPLETE"]


def test_native_preflight_exposes_no_suggestion_on_storage_failure():
    def run(args):
        if args[0] == "ffmpeg":
            return subprocess.CompletedProcess(args, 0, "h264_nvenc", "")
        if "ops/scripts/stream_v3_storage_guard.py" in args:
            assert args[:3] == ["/usr/bin/python3", "-I", "-B"]
            assert args[-4:] == ["--peak-bytes", str(13 * 1024**3), "--peak-inodes", "200000"]
            return subprocess.CompletedProcess(args, 1, "stream_reserve_exceeded", "")
        return subprocess.CompletedProcess(args, 0, "ok", "")
    report = cli.preflight(overlay="streaming", peak_bytes=13 * 1024**3, runner=run, which=lambda _: "/bin/true")
    assert [c["name"] for c in report["blockers"]] == ["storage:deployment"]
    assert not report["ok"] and report["next_apply_command"] is report["next_build_command"] is None


@pytest.mark.parametrize("last", ["BEGIN", "REQUESTED", "OUTCOME_UNKNOWN", "CONFIRMED"])
def test_no_effect_after_interruption_even_with_new_release(tmp_path, last, monkeypatch):
    journal = tmp_path / "recovery-images.jsonl"
    journal.write_bytes(source.encode(dict(image="x", release="old", outcome=last)) + b"\n")
    journal.chmod(0o600)
    original = journal.read_bytes()
    monkeypatch.setattr(recovery, "plan", lambda *_: pytest.fail("outstanding result was ignored"))
    with pytest.raises(ValueError, match="unresolved_previous"):
        recovery.protect({}, "new", tmp_path)
    assert journal.read_bytes() == original


def test_complete_history_retained_and_already_protected_is_noop(tmp_path, monkeypatch):
    journal = tmp_path / "recovery-images.jsonl"
    journal.write_bytes(source.encode(dict(release="old", outcome="COMPLETE")) + b"\n")
    journal.chmod(0o600)
    original = journal.read_bytes()
    monkeypatch.setattr(recovery, "plan", lambda *_: [])
    assert recovery.protect({}, "new", tmp_path) == 0
    assert journal.read_bytes() == original

@pytest.mark.parametrize("drift", ["dangling_ref", "config_collision", "unknown_config", "invalid_manifest"])
def test_invalid_targets_fail_before_cluster_access(tmp_path, drift):
    doc = synthetic_target()
    images = list(doc["images"].values())
    if drift == "dangling_ref":
        del doc["workloads"]["demo-1"]
    if drift == "config_collision":
        images[1]["config"] = images[2]["config"]
    if drift == "unknown_config":
        doc["workloads"]["stream-v3-youtube-backup"]["auto-dj"] = "sha256:" + "f" * 64
    if drift == "invalid_manifest":
        images[0]["manifest"] = "invalid"
    path = tmp_path / "target.json"
    path.write_bytes(source.encode(doc))
    with pytest.raises(ValueError):
        source.target(path)


@pytest.mark.parametrize("standby_present", [True, False])
def test_collector_and_monitor_agree_on_signed_facts(tmp_path, monkeypatch, standby_present):
    """Exercise the wire format with synthetic kubelet, containerd and CRI responses."""
    import importlib.util
    from datetime import datetime, timezone
    from types import SimpleNamespace
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

    receiver = ROOT / "monitoring-v4/src/stream_monitoring_v4/compatibility/dell_storage.py"
    spec = importlib.util.spec_from_file_location("storage_receiver", receiver)
    monitor = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(monitor)

    path = tmp_path / "target.json"
    path.write_bytes(source.encode(synthetic_target()))
    cfg, release = source.target(path)
    now = 1_800_000_000
    stamp = datetime.fromtimestamp(now - 5, timezone.utc).isoformat()
    boot_id = "12345678-1234-1234-1234-123456789abc"
    boot = tmp_path / "boot_id"
    boot.write_text(boot_id)
    node = {"metadata": {"name": "fixture", "uid": "example-node"}, "spec": {},
            "status": {"nodeInfo": {"bootID": boot_id}, "conditions": [
                {"type": "DiskPressure", "status": "False", "lastHeartbeatTime": stamp}]}}
    items = []
    for name, refs in cfg["workloads"].items():
        if not standby_present and name == "stream-v3-youtube-backup":
            continue
        containers = [dict(name=n, image=r) for n, r in refs.items()]
        items.append(dict(kind="Deployment", metadata=dict(name=name, generation=2),
                          spec=dict(replicas=1, template=dict(spec=dict(containers=containers))),
                          status=dict(observedGeneration=1, readyReplicas=1)))
    fs = dict(capacityBytes=CAPACITY, availableBytes=149_000_000_000, inodes=1000000, inodesFree=800000, time=stamp)
    summary = dict(nodeName="fixture", fs=fs, runtime=dict(imageFs=dict(fs, availableBytes=145_000_000_000)))
    listing, cri = ["REF TYPE DIGEST SIZE UNIT PLATFORMS LABELS"], []
    for ref, row in cfg["images"].items():
        full = "docker.io/library/" + ref
        listing.append(f"{full} type {row['manifest']} 10 MiB linux {source.PIN}")
        cri.append(dict(id=row["config"], repoTags=[full], repoDigests=[], pinned=True))
    prefix = "/api/v1/nodes/fixture/proxy/"
    responses = {
        ("kubectl", "get", "nodes", "-o", "json"): source.encode({"items": [node]}),
        ("kubectl", "get", "--raw", prefix + "configz"): source.encode({"kubeletconfig": CONFIG}),
        ("kubectl", "get", "deploy,cronjob", "-n", "stream-v3", "-o", "json"): source.encode({"items": items}),
        ("kubectl", "get", "--raw", prefix + "stats/summary"): source.encode({"node": summary}),
        ("ctr", "-n", "k8s.io", "images", "ls"): "\n".join(listing).encode(),
        ("crictl", "images", "-o", "json"): source.encode({"images": cri}),
    }
    local = SimpleNamespace(f_frsize=1, f_blocks=CAPACITY, f_files=1000000, f_favail=780000, f_bavail=147_000_000_000)
    monkeypatch.setattr(source, "BOOT", boot)
    monkeypatch.setattr(source, "k3s", lambda *args: responses.pop(args))
    monkeypatch.setattr(source, "os", SimpleNamespace(geteuid=lambda: 0, statvfs=lambda _: local,
                                                     stat=lambda _: SimpleNamespace(st_dev=1)))
    monkeypatch.setattr(source, "time", SimpleNamespace(time=lambda: now, CLOCK_BOOTTIME=7,
                                                       clock_gettime_ns=lambda _: 1000))
    row = source.collect(cfg, release)
    assert not responses
    key = Ed25519PrivateKey.generate()
    pub = key.public_key().public_bytes_raw().hex().encode() + b"\n"
    envelope = source.signed(row, key)
    assert guard.verify_sample(pub, envelope) == row
    values = monitor.Receiver(release, cfg["node_uid_sha256"]).validate(pub + envelope, now)
    assert values["available_bytes"] == 145_000_000_000 and values["inodes_free"] == 780000
    assert values["images_pinned"] == values["images_exact"] == values["images_required"] == 9
    assert values["backup_present"] == values["backup_desired"] == int(standby_present)
    assert values["workload_drift"] == int(not standby_present) and values["backup_ready"] == 0
