from pathlib import Path
from types import SimpleNamespace
import json

import pytest

from stream_core.engine.fifo_runtime import parse_sockets
from stream_core.engine.transport_telemetry import TelemetryFiles, TransportTelemetry
from stream_core.engine.ffmpeg_stderr import FFmpegStderrCapture, redact_stderr_line
from stream_core.engine.ffmpeg_args import build_output_args


def socket(cookie='a1', ack=100, *, pid=77, state='ESTAB', inode=1001):
    return (f'{state} 0 64 192.0.2.2:30000 192.0.2.1:1936 '
            f'users:(("ffmpeg",pid={pid},fd=3)) uid:0 ino:{inode} sk:{cookie}\n'
            f' cubic rto:250 bytes_sent:{ack+64} bytes_acked:{ack} notsent:64 unacked:2\n')


def test_pid_ownership_and_single_established_socket():
    text = socket('dead', pid=77, state='FIN-WAIT-1') + socket('beef', ack=222)
    value = parse_sockets(text, 77, (1936,))
    assert value['socket_cookie'] == 'beef' and value['bytes_acked'] == 222
    assert parse_sockets(text, 78, (1936,)) == {}
    assert parse_sockets(text, 77, (443,)) == {}
    assert parse_sockets(socket('a') + socket('b'), 77, (1936,)) == {}


def test_same_pid_new_connection_resets_socket_counter_not_process_generation(tmp_path):
    clock = [10.0]
    state = TransportTelemetry(77, 'engine:1:77', clock=lambda: clock[0])
    first = state.observe(parse_sockets(socket(ack=8_000_000), 77, (1936,)))
    assert first['reconnections_observed_total'] == 0
    assert first['connection_generation'] == 1
    clock[0] += 1
    state.observe(parse_sockets(socket(ack=8_000_500), 77, (1936,)))
    state.line('[tls @ 0x1] IO error: Connection reset by peer')
    clock[0] += 1
    state.observe({})
    state.line('[fifo @ 0x1] Recovery successful')
    metrics = parse_sockets(socket('b2', ack=2000, inode=1002), 77, (1936,))
    second = state.observe(metrics)
    assert second['ffmpeg_generation'] == first['ffmpeg_generation']
    assert second['connection_generation'] == 2 and second['reconnections_observed_total'] == 1
    assert second['fifo_recovery_reports_total'] == 1
    assert second['last_fifo_recovery_duration_sec'] == 1
    assert second['ack_bytes_observed_total'] == 8_002_500
    assert second['delivery_or_video_verified'] is False
    sink = TelemetryFiles(tmp_path)
    sink.write(second)
    sink.write(second)
    events = [json.loads(x) for x in (tmp_path/'ffmpeg-transport-events.jsonl').read_text().splitlines()]
    assert len(events) == len(second['events'])
    snapshot = json.loads((tmp_path/'ffmpeg-transport.json').read_text())
    assert snapshot['schema'] == 'stream_v3.ffmpeg_transport.v1'
    assert snapshot['connection_generation'] == 2
    assert snapshot['socket_cookie'] == 'b2'
    assert snapshot['tcp_metrics'] == metrics

    old_id, new_id = first['connection_id'], snapshot['connection_id']
    assert old_id and new_id and old_id != new_id
    connections = [e for e in events if e['kind'] == 'tcp_connection_observed']
    assert [(e['previous_connection_id'], e['connection_id'], e['initial']) for e in connections] == [
        ('', old_id, True), (old_id, new_id, False),
    ]
    transitions = [e for e in events if e['kind'] == 'transport_state_changed']
    assert [(e['previous'], e['state']) for e in transitions] == [
        ('STARTING', 'TCP_ESTABLISHED'), ('TCP_ESTABLISHED', 'ACK_ADVANCING'),
        ('ACK_ADVANCING', 'SOCKET_UNAVAILABLE'), ('SOCKET_UNAVAILABLE', 'TCP_ESTABLISHED'),
    ]
    assert 'stream_v3_ffmpeg_transport_reconnections_total 1\n' in (tmp_path/'ffmpeg-transport.prom').read_text()


@pytest.mark.parametrize('initial_ack', [0, 1])
def test_last_ack_progress_time_only_advances_with_acknowledged_bytes(monkeypatch, initial_ack):
    observed_at = '2026-11-22T00:00:00Z'
    monkeypatch.setattr('stream_core.engine.transport_telemetry.utc_now', lambda: observed_at)
    transport = TransportTelemetry(77, 'g')

    def observe(ack):
        return transport.observe(parse_sockets(socket(ack=ack), 77, (1936,)))

    first = observe(initial_ack)
    assert first['last_ack_progress_at'] == (observed_at if initial_ack else '')

    observed_at = '2026-11-22T00:00:01Z'
    progress = observe(initial_ack + 8)
    assert progress['last_ack_progress_at'] == observed_at

    observed_at = '2026-11-22T00:00:02Z'
    unchanged = observe(initial_ack + 8)
    assert unchanged['observed_at'] == observed_at
    assert unchanged['last_ack_progress_at'] == progress['last_ack_progress_at']
    assert observe(initial_ack + 4)['state'] == 'COUNTER_REGRESSION'


def test_event_snapshot_accounts_for_history_lost_before_the_next_read():
    transport = TransportTelemetry(77, 'g')
    first = transport.observe({})
    assert first['events_overwritten_total'] == 0
    for _ in range(150):
        transport.line('[fifo @ 0x1] queue overflow')

    snapshot = transport.observe({})
    events = snapshot['events']
    lost = snapshot['events_overwritten_total']
    assert lost > 0
    assert lost == events[0]['sequence'] - 1
    assert lost + len(events) == len(first['events']) + 150


def test_counter_regression_is_unknown_and_ack_stall_requires_pending_data():
    clock = [0.0]
    state = TransportTelemetry(77, 'g', clock=lambda: clock[0])
    state.observe(parse_sockets(socket(ack=100), 77, (1936,)))
    clock[0] = 5
    assert state.observe(parse_sockets(socket(ack=100), 77, (1936,)))['state'] == 'TCP_ACK_STALLED'
    assert state.observe(parse_sockets(socket(ack=50), 77, (1936,)))['state'] == 'COUNTER_REGRESSION'
    assert state.observe(parse_sockets(socket(ack=200), 77, (1936,)))['state'] == 'ACK_ADVANCING'


@pytest.mark.parametrize(('elapsed', 'send_q', 'notsent', 'unacked', 'expected'), [
    (5.0, 0, 0, 0, 'TCP_ESTABLISHED'),
    (3.99, 1, 0, 0, 'TCP_ESTABLISHED'),
    (4.0, 1, 0, 0, 'TCP_ACK_STALLED'),
    (4.0, 0, 1, 0, 'TCP_ACK_STALLED'),
    (4.0, 0, 0, 1, 'TCP_ACK_STALLED'),
])
def test_unchanged_ack_stalls_after_four_seconds_with_pending_data(
    elapsed, send_q, notsent, unacked, expected,
):
    now = 0.0
    transport = TransportTelemetry(77, 'g', clock=lambda: now)
    metrics = {
        'socket_cookie': 'a1', 'socket_inode': '1001', 'bytes_acked': 100,
        'send_q': send_q, 'notsent': notsent, 'unacked': unacked,
    }
    transport.observe(metrics)
    now = elapsed
    assert transport.observe(metrics)['state'] == expected


def test_ack_progress_restarts_the_stall_timer():
    now = 100.0
    transport = TransportTelemetry(77, 'g', clock=lambda: now)
    metrics = parse_sockets(socket(ack=100), 77, (1936,))
    assert transport.observe(metrics)['state'] == 'TCP_ESTABLISHED'

    now = 103.0
    metrics = parse_sockets(socket(ack=120), 77, (1936,))
    assert transport.observe(metrics)['state'] == 'ACK_ADVANCING'
    now = 106.0
    assert transport.observe(metrics)['state'] == 'TCP_ESTABLISHED'
    now = 107.0
    assert transport.observe(metrics)['state'] == 'TCP_ACK_STALLED'


@pytest.mark.parametrize('missing', ['socket_cookie', 'socket_inode'])
def test_partial_socket_identity_does_not_record_a_connection(missing):
    transport = TransportTelemetry(77, 'g')
    metrics = parse_sockets(socket(), 77, (1936,))
    del metrics[missing]
    observation = transport.observe(metrics)
    assert observation['state'] == 'SOCKET_UNAVAILABLE'
    assert observation['connections_observed_total'] == 0


def test_unobserved_error_has_no_invented_recovery_duration():
    state = TransportTelemetry(77, 'g')
    state.line('[fifo @ 0x1] Recovery successful')
    value = state.observe({})
    assert value['last_fifo_recovery_duration_sec'] is None
    assert value['fifo_recovery_reports_total'] == 1


def test_event_journal_can_live_on_persistent_storage_separate_from_snapshot(tmp_path):
    state = TransportTelemetry(77, 'g')
    value = state.observe(parse_sockets(socket(), 77, (1936,)))
    TelemetryFiles(tmp_path/'run', journal_root=tmp_path/'persistent').write(value)
    assert (tmp_path/'persistent/ffmpeg-transport-events.jsonl').exists()
    assert not (tmp_path/'run/ffmpeg-transport-events.jsonl').exists()
    assert (tmp_path/'run/ffmpeg-transport.prom').exists()


def test_inner_timeout_and_finite_retries(monkeypatch):
    monkeypatch.setenv('FFMPEG_RW_TIMEOUT_ENABLED', '1')
    monkeypatch.setenv('FFMPEG_RW_TIMEOUT_USEC', '3000000')
    cfg = SimpleNamespace(test_mode=False, relay_primary_url='', use_fifo_recovery=True,
        fifo_recovery_wait_sec=.2, fifo_max_recovery_attempts=20, fifo_queue_size=32,
        fifo_drop_pkts_on_overflow=True, fifo_restart_with_keyframe=True,
        rtmp_url='rtmps://example.invalid/relay')
    args = build_output_args(cfg)
    assert '-rw_timeout' not in args
    assert args[args.index('-format_opts')+1] == 'rw_timeout=3000000'
    assert args[args.index('-recovery_wait_time')+1] == '0.2'
    cfg.fifo_max_recovery_attempts = 0
    with pytest.raises(ValueError, match='FINITE'):
        build_output_args(cfg)


def test_stderr_capture_redacts_all_rtmp_destinations_and_updates_facts(tmp_path):
    import io
    value = ('[fifo @ x] Recovery successful\n'
             "Output to rtmps://user:password@example.invalid:443/app/stream-secret?token=secret\n")
    capture = FFmpegStderrCapture(path=tmp_path/'stderr.jsonl', max_bytes=4096,
        backup_count=1, run_id='r', ffmpeg_pid=77, stream_generation='g')
    capture.start(io.BytesIO(value.encode()))
    result = capture.stop()
    assert not result['capture_error']
    stored = (tmp_path/'stderr.jsonl').read_text()
    assert 'password' not in stored and 'stream-secret' not in stored and 'token=secret' not in stored
    assert capture.transport.observe({})['fifo_recovery_reports_total'] == 1
    assert redact_stderr_line('rtmp://host/live2/key') == 'rtmp://host/live2/***'
