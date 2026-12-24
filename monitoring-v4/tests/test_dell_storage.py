"""Verify observation identity, missing data and alert continuity offline."""
import io
import json
from datetime import datetime, timezone
from unittest.mock import patch

import pytest
from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from stream_monitoring_v4.compatibility import dell_storage as observer
from stream_monitoring_v4.compatibility import twitch_alert_notify as notify


NOW = 1_800_000_000
PRESSURE, IMAGES, BACKUP = notify.STORAGE_ALERTS
UNAVAILABLE = "StreamV3DellStorageObservationUnavailable"


def payload(offset=0):
    return dict(schema="stream-v3.storage-facts.v1", source="dell-stream-runtime", target="a"*64,
                release="b"*64, boot="12345678-1234-1234-1234-123456789012", sequence=1000+offset,
                observed_at=NOW+offset,
                metrics=dict(available_bytes=147_000_000_000, capacity_bytes=500235124736,
                             eviction_bytes=25011756609, gc_safe_bytes=80037619958, gc_target_bytes=100047024948,
                             images_exact=9, images_pinned=9, images_required=9, inodes=31064064, inodes_free=28285710,
                             parallel_bytes=2147483648, pressure=0, reclaim_bytes=75035269828, reserve_bytes=105049376195,
                             shared_node=1, taint=0, workload_drift=0, sampled_at=NOW+offset-1,
                             backup_present=1, backup_desired=0, backup_ready=0))


def sign(data, key=None):
    key = key or Ed25519PrivateKey.generate()
    body = json.dumps(data, allow_nan=False, sort_keys=True, separators=(",", ":")).encode()
    doc = dict(facts=data, signature=key.sign(observer.DOMAIN + body).hex())
    return key.public_key().public_bytes_raw().hex().encode()+b"\n"+json.dumps(doc).encode()+b"\n"


def receiver():
    return observer.Receiver("b"*64, "a"*64)


def test_valid_signed_observation_exports_only_numeric_capacity_fields():
    raw = sign(payload())
    with patch.object(observer, "pull", return_value=raw), patch.object(observer.time, "time", return_value=NOW):
        body = receiver().metrics().decode()
    values = {line.split()[0]: int(line.split()[1]) for line in body.splitlines() if not line.startswith("#")}
    assert len(values) == 22
    assert body.count("# HELP ") == body.count("# TYPE ") == 22 and len(body) < 16384
    assert values[observer.PREFIX+"valid"] == 1 and values[observer.PREFIX+"images_pinned"] == 9
    assert set(values) == {observer.PREFIX + name for name in {"valid", *payload()["metrics"]}}
    assert observer.COMMAND[-2:] == ["/run/stream-v3-storage/verify.pub", "/run/stream-v3-storage/facts.json"]
    assert "-oStrictHostKeyChecking=yes" in observer.COMMAND


def test_no_replay_freshening_or_same_sequence_change():
    raw = sign(payload())
    r = receiver()
    initial = r.validate(raw, NOW)
    assert r.validate(raw, NOW+45) == initial
    with pytest.raises(ValueError):
        r.validate(raw, NOW+120)
    with pytest.raises(ValueError):
        r.validate(sign(payload(-1)), NOW+1)
    with pytest.raises(ValueError):
        r.validate(sign({**payload(1), "sequence": 1000}), NOW+1)
    assert r.validate(sign(payload(45)), NOW+45)["sampled_at"] == NOW+44
    assert r.validate(sign({**payload(55), "sequence": 1, "boot": "f"*8+"-ffff-ffff-ffff-"+"f"*12}), NOW+55)
    with pytest.raises(ValueError):
        r.validate(raw, NOW+56)


@pytest.mark.parametrize(("key", "value"), [
    ("target", "other"), ("source", "other"), ("release", "old"), ("schema", "other"),
    ("sequence", -1), ("boot", "other"), ("observed_at", NOW+3), ("observed_at", NOW-121),
    ("inodes_free", 9999999999), ("images_pinned", 10), ("images_exact", 8), ("taint", 2),
    ("sampled_at", NOW-61), ("available_bytes", -1), ("available_bytes", 10**12), ("pressure", True),
    ("reserve_bytes", 0), ("inodes", 0), ("workload_drift", None), ("extra", 1), ("backup_present", 0),
])
def test_signature_alone_is_not_sufficient(key, value):
    row = payload()
    (row if key in row else row["metrics"])[key] = value
    with pytest.raises((ValueError, TypeError)):
        receiver().validate(sign(row), NOW)


def test_tamper_and_transport_error_never_republish_last_good_data():
    raw = sign(payload())
    changed = raw.replace(b"147000000000", b"146000000000")
    r = receiver()
    assert r.validate(raw, NOW)["images_required"] == 9
    with pytest.raises(InvalidSignature):
        r.validate(changed, NOW)
    for data in (b"", b"null\n{}\n", b"x"*20_000, changed, Exception):
        with patch.object(observer, "pull", return_value=data,
                          side_effect=TimeoutError if data is Exception else None):
            emitted = r.metrics().splitlines()
            assert [line for line in emitted if not line.startswith(b"#")] == [b"stream_v3_dell_storage_valid 0"]


def alert(name, severity="critical"):
    return dict(labels=dict(alertname=name, component="dell-storage", severity=severity),
                activeAt=datetime.fromtimestamp(NOW-10, timezone.utc).isoformat(), state="firing")


def sample(when, pressure=0, images=0, backup=0):
    return dict(sample_at=when-1, pressure_level=pressure, images_level=images,
                headroom_bytes=123456789, free_inode_ratio=0.3, backup_state=backup)


def plan(alerts, state, at, evidence):
    return notify.plan(alerts, state, at, repeat_sec=3600, storage=evidence)


@pytest.mark.parametrize("name", [PRESSURE, IMAGES, BACKUP, UNAVAILABLE])
def test_display_only_never_notifies_escalates_or_resolves(name):
    # A stale rule cannot cause a warning, escalation or orphaned recovery message.
    state = {}
    for t in (NOW, NOW + 8000, NOW + 90000):
        msgs, state = plan([alert(name, "warning")], state, t, sample(t, 1, 1))
        assert (msgs, state) == ([], {})
    k = notify.key(alert(name, "warning"))
    old = {k: dict(name=name, since=NOW-10, notification_status={"severity": "warning"})}
    assert plan([], old, NOW, sample(NOW)) == ([], {})
    if name == UNAVAILABLE:
        assert plan([alert(name)], {}, NOW, None) == ([], {})


def test_one_critical_start_no_repeat_then_two_new_readings_to_resolve():
    msgs, state = plan([alert(PRESSURE)], {}, NOW, sample(NOW, 2))
    assert len(msgs) == len(state) == 1 and msgs[0]["channel"] == "slack" and "headroom" in msgs[0]["content"]
    assert not plan([alert(PRESSURE)], state, NOW+86400, sample(NOW+86400, 2))[0]
    for offset, observation in [(90, None), (120, sample(NOW+120, 2)), (150, sample(NOW+150)),
                                (180, sample(NOW+150)), (210, None), (240, sample(NOW+240))]:
        messages, state = plan([], json.loads(json.dumps(state)), NOW+offset, observation)
        assert messages == [] and len(state) == 1
    messages, cleared = plan([], state, NOW+270, sample(NOW+270))
    assert not cleared and len(messages) == 1 and "Resolved after" in messages[0]["content"]
    assert notify.deliver_plan(messages, cleared, state, lambda *_: False) == state
    assert notify.deliver_plan(messages, cleared, state, lambda *_: True) == {}


@pytest.mark.parametrize("name", [PRESSURE, IMAGES, BACKUP])
def test_missing_series_prior_or_delayed_samples_cannot_clear_episodes(name):
    msgs, state = plan([alert(name)], {}, NOW, None)
    assert len(msgs) == 1
    assert notify.deliver_plan(msgs, state, {}, lambda _: False) == {}
    for offset, obs in [(20, sample(NOW-20)), (60, sample(NOW+60)), (240, sample(NOW+240)),
                        (300, None), (360, sample(NOW+360))]:
        msgs, state = plan([], state, NOW+offset, obs)
        assert not msgs and len(state) == 1
    msgs, state = plan([], state, NOW+405, sample(NOW+405))
    assert len(msgs) == 1 and not state


def test_missing_images_not_masked_by_capacity_recovery():
    alerts = [alert(PRESSURE), alert(IMAGES)]
    _, state = plan(alerts, {}, NOW, None)
    for at in (NOW+60, NOW+105):
        msgs, state = plan([], state, at, sample(at, images=2))
    assert len(msgs) == 1 and PRESSURE in msgs[0]["key"]
    assert len(state) == 1 and next(iter(state.values()))["name"] == IMAGES


def test_recovery_from_critical_can_leave_unprotected_images_without_warning_delivery():
    deliveries = []

    def sender(_url, content, _username, channel):
        deliveries.append((channel, content))
        return channel == "discord"

    def send(message):
        return notify.send_with_fallback(message, {"slack": "fixture", "discord": "fixture"},
                                         "fixture", sender=sender)

    state = {}
    for i, level in enumerate([1, 2, 2, 1, 1, 0]):
        now = NOW + 45 * i
        alerts = [alert(IMAGES, "critical" if level == 2 else "warning")] if level else []
        messages, proposed = plan(alerts, state, now, sample(now, images=level))
        state = notify.deliver_plan(messages, proposed, state, send)
        if i == 0:
            assert not state and not deliveries
        if 0 < i < 4:
            assert len(state) == 1 and all("Resolved after" not in text for _, text in deliveries)
        if i in (1, 2):
            row, = state.values()
            assert row["channel"] == "discord" and row["preferred_channel"] == "slack"
            assert len(deliveries) == 2
    assert not state
    assert [channel for channel, _ in deliveries] == ["slack", "discord", "discord"]
    assert "Slack send failed" in deliveries[1][1]
    assert "identities match" in deliveries[2][1] and "pinned" not in deliveries[2][1]


@pytest.mark.parametrize(("restored", "text"), [(0, "startup is unconfirmed"), (2, "requested backup replicas are Ready")])
def test_backup_request_clear_is_not_startup_proof(restored, text):
    msgs, state = plan([alert(BACKUP, "critical")], {}, NOW, sample(NOW, backup=1))
    assert len(msgs) == 1 and msgs[0]["channel"] == "slack"
    for i, value in enumerate([1, 3, 2 - restored, restored, restored], start=1):
        at = NOW + i*45
        msgs, state = plan([], state, at, sample(at, backup=value))
        if i < 5:
            assert not msgs and len(state) == 1
    assert len(msgs) == 1 and text in msgs[0]["content"] and not state


def test_fetch_missing_stale_invalid_ambiguous():
    def result(vals, duplicate=False):
        rows = [{"metric": {"__name__": "stream_v3:dell_storage_"+name}, "value": [NOW, str(val)]}
                for name, val in vals.items()]
        data = dict(status="success", data=dict(resultType="vector", result=rows+(rows[:1] if duplicate else [])))
        with patch.object(notify.urllib.request, "urlopen", return_value=io.BytesIO(json.dumps(data).encode())):
            return notify.fetch_storage(NOW)
    assert result(sample(NOW)) == sample(NOW)
    assert result(sample(NOW), True) is None
    assert result(sample(NOW-150)) is None
    assert result(sample(NOW+5)) is None
    assert result(sample(NOW, images=float("nan"))) is None
    assert result(dict(sample_at=NOW-1)) is None
    assert result({}) is None

def test_storage_uses_a_closed_alert_list_in_the_live_planner_path():
    from types import SimpleNamespace
    unknown = alert("UnknownStorageRule")
    critical = alert(PRESSURE)
    unrelated = alert("RelayDiskSpaceLow", "warning")
    unrelated["labels"]["component"] = "relay"
    reading = SimpleNamespace(boot="test", mono=100, wall=NOW)
    messages, state = notify.plan(
        [unknown, critical, alert(IMAGES, "warning"), unrelated], {}, NOW, repeat_sec=30,
        observation_evidence={}, reading=reading, storage=sample(NOW, pressure=2),
    )
    assert set(state) == {notify.key(critical), notify.key(unrelated)}
    assert {m["key"] for m in messages} == set(state)
    assert any("headroom" in m["content"] for m in messages)
