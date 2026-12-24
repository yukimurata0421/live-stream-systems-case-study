"""The public feed must not mix samples, export raw labels or reuse a good verdict."""
from http.client import IncompleteRead
import importlib.util
import json
from pathlib import Path
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit


SOURCE = Path(__file__).resolve().parents[1] / 'ops/scripts/stream_v3_public_projection.py'
spec = importlib.util.spec_from_file_location('public_observability', SOURCE)
projection = importlib.util.module_from_spec(spec)
spec.loader.exec_module(projection)
NOW = 1_800_000_000
TICK = NOW - 4.625


def data(**overrides):
    values = dict(sample_at=NOW-30, sampled_at=NOW-30, pressure_level=0, headroom_bytes=42_875_000_000,
                  images_level=0, backup_state=0, images_required=9, images_pinned=9, shared_node=1)
    rows = []
    for key, value in (values | overrides).items():
        if key in ('sampled_at', 'images_required', 'images_pinned', 'shared_node'):
            labels = {'__name__': 'stream_v3_dell_storage_' + key, 'job': 'stream_v3_dell_storage',
                      'instance': 'private-source', 'internal': 'never-publish'}
            ts = TICK - 10
        else:
            labels = {'__name__': 'stream_v3:dell_storage_' + key}
            ts = TICK
        rows.append({'metric': labels, 'values': [[ts - 30, '991'], [ts, str(value)]]})
    return rows


class PublicObservability(unittest.TestCase):
    def read(self, rows, tick=TICK):
        stamps = [{'metric': {}, 'value': [NOW, str(tick)]}]
        with patch.object(projection, 'prom', side_effect=[stamps, rows]):
            return projection.storage_observability(NOW)

    def test_public_allowlist_and_evaluation_time(self):
        inputs = [[{'metric': {}, 'value': [NOW, str(TICK)]}], data()]
        with patch.object(projection, 'local_url', side_effect=[
                {'status': 'success', 'data': {'result': items}} for items in inputs]) as fetch:
            result = projection.storage_observability(NOW)
        self.assertEqual(result, dict(observed_at=NOW-30, headroom_gb=42.9, storage='normal',
                                      images='protected', images_required=9, images_protected=9,
                                      backup='idle', shared_host=True))
        self.assertNotIn('private', json.dumps(result))
        self.assertEqual(len(fetch.call_args_list), 2)
        for call, at in zip(fetch.call_args_list, (NOW, TICK)):
            url = urlsplit(call.args[0])
            self.assertEqual(url.path, '/api/v1/query')
            self.assertEqual(float(parse_qs(url.query)['time'][0]), at)
            self.assertEqual(call.kwargs['timeout'], 1)

    def test_states_come_from_rules_including_positive_headroom_watch_and_drift(self):
        for code, state in enumerate(('idle', 'starting', 'ready', 'missing')):
            v = self.read(data(pressure_level=1, images_level=1, images_pinned=3,
                               images_required=4, backup_state=code, shared_node=0))
            self.assertEqual((v['storage'], v['images'], v['backup'], v['shared_host']),
                             ('watch', 'unprotected', state, False))
            self.assertEqual((v['images_protected'], v['images_required']), (3, 4))
        v = self.read(data(pressure_level=2, headroom_bytes=-1_250_000_000, images_level=2))
        self.assertEqual((v['storage'], v['images']), ('critical', 'mismatch'))
        self.assertLess(v['headroom_gb'], 0)

    def test_missing_stale_or_contradictory_observations_do_not_reuse_values(self):
        rows = data()
        for sample in ([], rows[:-1], rows + rows[:1], data(images_required=0),
                       data(images_pinned=8), data(images_level=1), data(images_pinned=10),
                       data(shared_node=2), data(images_level=-1), data(backup_state=4),
                       data(pressure_level='NaN'), data(headroom_bytes='inf'), data(images_pinned=0.5),
                       data(sample_at=NOW-31), data(sample_at=NOW-121, sampled_at=NOW-121),
                       data(sample_at=NOW+3, sampled_at=NOW+3), data(unexpected=1)):
            self.assertIsNone(self.read(sample))
        for tick in (NOW-76, NOW+1, float('nan')):
            self.assertIsNone(self.read(rows, tick))
        for i in range(len(rows)):
            mixed = data()
            mixed[i]['values'][-1][0] -= 1
            self.assertIsNone(self.read(mixed))
        rows[-1]['metric']['instance'] = 'other'
        self.assertIsNone(self.read(rows))

    def test_query_errors_are_local_to_the_optional_field(self):
        for failure in (TimeoutError(), IncompleteRead(b''), {'status': 'error'}, {},
                        {'status': 'success', 'warnings': ['partial'], 'data': {'result': []}}):
            with patch.object(projection, 'local_url', side_effect=[failure]):
                self.assertIsNone(projection.storage_observability(NOW))

    def test_bundle_and_publisher_keep_the_original_eight_files_and_checks(self):
        from tempfile import TemporaryDirectory
        from types import SimpleNamespace
        import collect_observation_bundle as receiver

        name = 'stream-v3-prometheus.json'
        self.assertEqual(set(projection.FILES), set(receiver.FILES))
        self.assertEqual(len(projection.FILES), 8)
        def metrics():
            return dict(schema=receiver.FILES[name], generated_at=NOW,
                        items=[{'id': 'cra_issue'}], summary={'total': 1})
        legacy = SimpleNamespace(collect_prometheus=metrics, collect_loki=metrics,
                                 attach_subsystem_details=lambda *args, **kwargs: None)
        clock = SimpleNamespace(wall=NOW, mono=1_000, boot='demo')
        with (
            TemporaryDirectory() as empty,
            patch.object(projection, 'module', return_value=legacy),
            patch.object(projection.timing, 'capture', return_value=clock),
            patch.object(projection, 'command', side_effect=OSError),
            patch.object(projection, 'local_url', side_effect=TimeoutError),
            patch.object(projection, 'prom', side_effect=[
                [{'metric': {}, 'value': [NOW, str(TICK)]}], data(), TimeoutError(),
            ]),
        ):
            (Path(empty) / "subsystems_status.json").write_text("{}")
            initial = projection.build(Path(empty))
            repeated = projection.build(Path(empty), previous=initial)
        for packet in (initial, repeated):
            self.assertNotIn(name, packet['errors'])
            value = receiver.validate(name, packet['artifacts'][name]['value'])
            self.assertEqual(value['items'], metrics()['items'])
            self.assertEqual(value['summary'], metrics()['summary'])
            self.assertNotIn('never-publish', json.dumps(value))
        self.assertEqual(initial['artifacts'][name]['value']['observability']['images_protected'], 9)
        self.assertIsNone(repeated['artifacts'][name]['value']['observability'])


if __name__ == '__main__':
    unittest.main()
