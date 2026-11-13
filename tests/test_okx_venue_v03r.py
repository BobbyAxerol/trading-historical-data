"""Finite synthetic fixtures; no real network, host writes, Docker or systemd."""
from dataclasses import asdict
import datetime as dt
import json
import io
from pathlib import Path
import tempfile
import unittest
import zipfile
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_bars import Instrument, MINUTE
from collectors.okx.venue_journal import encoded
from collectors.okx.venue_native_rest import MinuteRequest, NativeMinuteJournal
from collectors.okx.venue_v03r_packet import (CAPS, CORE5, END_MS, HARD_DEADLINE, LATEST_ADMISSION,
    NativeTransport, OLD_RESPONSE, START_MS, coverage, validate_native)
from tests.test_okx_venue_minute_transport import Clock, Opener, Response
from tools.okx_venue_v03r_worker import capture
from tools.run_okx_venue_v03r_20261113 import (terminal_state, IMAGE, docker_argv,
    fixture_script, frozen_sources, TESTS)


def request(symbol=CORE5[0]):
    return MinuteRequest('minute', asdict(Instrument(symbol, 'SWAP', symbol.split('-')[0], 'USDT')), START_MS, END_MS)


def candle(stamp):
    return [str(stamp), '10', '11', '9', '10', '100', '1', '10', '1']


class V03RPureTests(unittest.TestCase):
    def test_namespace_successor_is_separate_and_charges_old_preparation(self):
        from tools import run_okx_venue_v03r_20261113 as control
        fields = ('ROOT', 'UNIT', 'NAME', 'APPROVAL', 'PREP_CPU', 'PRIOR_PREP_CPU', 'PRIOR_PREP_READ', 'NAMESPACE_AMENDMENT')
        with patch.multiple(control, **{k: getattr(control, k) for k in fields}):
            control.configure_namespace_amendment()
            self.assertEqual(control.ROOT.name, '20261113-v03r1-v1')
            self.assertIn('V03R1', control.APPROVAL)
            self.assertEqual(control.PRIOR_PREP_CPU+control.PREP_CPU, 180)
            self.assertEqual(control.PRIOR_PREP_READ, 128*1024**2)
            self.assertIn('--namespace-amendment-approved', control.command('a'*64, '--observe-approved')[-1])
            with self.assertRaises(QualificationError):
                control.configure_namespace_amendment()

    def test_frozen_public_namespaces_are_explicit_not_installed_fallback(self):
        from tools.okx_overnight.n02_bundle import pack
        from tools import run_okx_venue_v03r_20261113 as control
        # Self-contained fixture also works in network-none image with NO repo
        # mounted. Do not accidentally validate the host checkout instead.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            fixtures = {'tools/run_okx_venue_v03r_20261113.py': 'pass\n',
                'tools/okx_venue_v03r_worker.py': 'pass\n', 'tests/__init__.py': '',
                'tests/test_example.py': 'pass\n', 'primus/__init__.py': '',
                'primus/historical_market_data/__init__.py': 'import data_loader\n',
                'data_loader.py': 'pass\n'}
            for name, source in fixtures.items():
                path = root/name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(source)
            with patch.object(control, 'REPO', root):
                sources = frozen_sources(['tests.test_example'])
            raw, pins = pack(sources)
            for name in ('primus/__init__.py', 'primus/historical_market_data/__init__.py', 'data_loader.py'):
                self.assertIn(name, pins)
                with zipfile.ZipFile(io.BytesIO(raw)) as archive:
                    self.assertEqual(archive.read(name), sources[name])

    def test_frozen_fixture_verifies_all_reader_origins(self):
        script = fixture_script(['tests.test_okx_venue_v03r'])
        compile(script, '<v03r-fixture>', 'exec')
        self.assertIn("('primus','primus.historical_market_data','data_loader')", script)
        self.assertIn("p.startswith('SOURCE/')", script)
        self.assertIn('V03R_FIXTURE_AMBIENT_READER_FORBIDDEN', script)

    def test_exact_dates_slots_and_debits(self):
        self.assertEqual(dt.datetime.fromtimestamp(START_MS/1000, dt.timezone.utc).isoformat(), '2026-10-05T00:00:00+00:00')
        self.assertEqual((END_MS-START_MS)//MINUTE, 54720)
        self.assertEqual(5*((END_MS-START_MS)//MINUTE), 273600)
        self.assertEqual(HARD_DEADLINE-LATEST_ADMISSION, 2700)
        self.assertEqual(dt.datetime.fromtimestamp(HARD_DEADLINE, dt.timezone.utc).isoformat(), '2026-11-14T01:00:00+00:00')
        self.assertEqual(CAPS['attempts']-16, 984)

    def test_strict_native_allowlist(self):
        r = request()
        validate_native(r.path, r.params())
        for path, params in [(r.path, r.params()|{'instId': 'BTC-USDT'}),
            (r.path, r.params()|{'after': str(END_MS+MINUTE)}),
            (r.path, r.params()|{'before': str(START_MS)}),
            (r.path, r.params()|{'limit': '100'}), ('/api/v5/account/balance', r.params())]:
            with self.assertRaises(QualificationError):
                validate_native(path, params)

    def test_priority_running_or_oom_never_settled(self):
        actual = dict(Image=IMAGE, RestartCount=0, State=dict(OOMKilled=False, Dead=False,
            Running=True, Status='running', Error=''), HostConfig=dict(RestartPolicy=dict(Name='no')))
        self.assertFalse(terminal_state(actual))
        actual['State'].update(Running=False, Status='exited')
        self.assertTrue(terminal_state(actual))
        actual['State']['OOMKilled'] = True
        with self.assertRaises(QualificationError):
            terminal_state(actual)

    def test_docker_resources_and_no_build_or_pull(self):
        argv = docker_argv('a'*64)
        for key, value in [('--cpus', '2'), ('--memory', '2g'), ('--memory-swap', '2g'),
            ('--pids-limit', '128'), ('--restart', 'no'), ('--pull', 'never')]:
            self.assertEqual(argv[argv.index(key)+1], value)
        self.assertEqual(sum('dst=/lease' in word for word in argv), 5)

    def test_durable_old_counters_and_new_request_spacing(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)/'transport'
            clock = Clock()
            def before():
                state = json.loads((root/'budget.json').read_bytes())
                self.assertGreaterEqual(state['attempts'], 17)
                self.assertEqual(state['reserved_bytes'], 2*1024**2)
            opener = Opener(Response(), Response(), before=before)
            with NativeTransport(root, lambda: None, opener=opener, clock=clock, sleep=clock.sleep) as transport:
                for _ in range(2):
                    transport.json(request().path, request().params())
                self.assertEqual(transport.state['attempts'], 18)
                self.assertEqual(transport.state['response_bytes'], OLD_RESPONSE+2*len(b'{"code":"0","data":[]}'))
                self.assertGreaterEqual(clock.value, 101.01)
            with self.assertRaises(QualificationError):
                NativeTransport(root, lambda: None, opener=Opener())

    def test_attempt_cap_and_unknown_failure_stop_no_retry(self):
        with tempfile.TemporaryDirectory() as tmp:
            opener = Opener(Response())
            with NativeTransport(Path(tmp)/'transport', lambda: None, opener=opener) as transport:
                transport._state['attempts'] = 1000
                with self.assertRaises(QualificationError):
                    transport.json(request().path, request().params())
                self.assertFalse(opener.requests)


class V03RJournalTests(unittest.TestCase):
    def test_streaming_coverage_exposes_internal_and_edge_gaps(self):
        with tempfile.TemporaryDirectory() as tmp, NativeMinuteJournal(Path(tmp)/'journal', guard=lambda: None) as journal:
            binding = journal.window(request())
            journal.ingest(binding, encoded(dict(code='0', data=[candle(START_MS+MINUTE), candle(START_MS+3*MINUTE)])),
                observed_ms=END_MS+MINUTE)
            actual = coverage(journal, binding)
            self.assertEqual(actual['observed_unique_slots'], 2)
            self.assertEqual(actual['missing_slots'], 54718)
            self.assertEqual(len(actual['gap_intervals']), 3)
            self.assertFalse(actual['requested_window_complete'])

    def test_capture_empty_is_unresolved_and_not_complete(self):
        class Transport:
            state = dict(attempts=21)
            def json(self, path, params):
                validate_native(path, params)
                return encoded(dict(code='0', data=[])), END_MS+MINUTE
        with tempfile.TemporaryDirectory() as tmp, NativeMinuteJournal(Path(tmp)/'journal', guard=lambda: None) as journal:
            instruments = [Instrument(s, 'SWAP', s.split('-')[0], 'USDT') for s in CORE5]
            actual = capture(journal, Transport(), instruments, lambda value: None)
            self.assertEqual(len(actual), 5)
            self.assertTrue(all(r['source_status'] == 'SOURCE_EMPTY_UNRESOLVED' and r['missing_slots'] == 54720 for r in actual))

    def test_capture_recovers_retained_pending_before_any_get(self):
        class Crash(Exception):
            pass
        def fault(stage):
            if stage == 'after_part_fsync':
                raise Crash()
        class Transport:
            state = dict(attempts=16)
            calls = 0
            def json(self, path, params):
                self.calls += 1
                return encoded(dict(code='0', data=[])), END_MS+MINUTE
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)/'journal'
            with NativeMinuteJournal(root, guard=lambda: None, fault=fault) as journal:
                binding = journal.window(request())
                with self.assertRaises(Crash):
                    journal.ingest(binding, encoded(dict(code='0', data=[candle(START_MS)])), observed_ms=END_MS+MINUTE)
            with NativeMinuteJournal(root, guard=lambda: None) as journal:
                transport = Transport()
                actual = capture(journal, transport, [Instrument(s, 'SWAP', s.split('-')[0], 'USDT') for s in CORE5], lambda v: None)
                self.assertEqual(actual[0]['observed_unique_slots'], 1)
                self.assertEqual(transport.calls, 4)  # First symbol recovered to boundary: zero GET.


if __name__ == '__main__':
    unittest.main()
