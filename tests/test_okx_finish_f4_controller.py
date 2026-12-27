"""Generated controller orchestration models, NOT live commissioning."""
from contextlib import ExitStack, contextmanager
from copy import deepcopy
import hashlib
import json
import sqlite3
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import f_finish_budget as finite
from tools.okx_overnight import f_finish_f4_controller as controller
from tools.okx_overnight import f_finish_f4_whole_fit as fit
from tests.test_okx_finish_f4_worker import registration, NOW, ACT, PIN, CID


def encoded(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':')).encode()


def put(path, value):
    raw = encoded(value);path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(raw)
    return hashlib.sha256(raw).hexdigest()


def modeled_fit(source, manifest):
    pins = dict.fromkeys(fit.PINS, 'a'*64)
    pins.update(source_sha256=source, manifest_sha256=manifest)
    terms = fit.documented_subset(pins=pins)
    for name, term in terms.items():
        term['qualified'] = True;term['evidence_sha256'] = term['evidence_sha256'] or 'a'*64
        term['cost'] = {key: (0 if value is None else value) for key, value in term['cost'].items()}
    cap = finite.costs(cpu_millis=10**8, read_bytes=10**12, output_bytes=10**9,
        requests=4000, response_bytes=10**9)
    return fit.report(terms=terms, pins=pins, scope=fit.SCOPE,
        f4_remaining=cap, whole_remaining=cap, daily_remaining=dict(cap,wall_millis=14400000),
        available_wall_millis=10**8, temp_cap_bytes=10**9)


@contextmanager
def model(mode='canary'):
    with tempfile.TemporaryDirectory() as directory, ExitStack() as stack:
        root = Path(directory).resolve();folder = root/('f4-stage-1/'+mode)
        folder.mkdir(parents=True);source = root/'source.zip';source.write_bytes(b'generated-fixture')
        reg = registration();reg.update(mode=mode, relative_folder='f4-stage-1/'+mode,
            source_zip_sha256=hashlib.sha256(source.read_bytes()).hexdigest(),
            container_name='primus-hmd-okx-f4-modeled-'+mode)
        receipt = dict(status='F4_ACTUAL_SIX_FAMILY_CYCLE_PUBLICATION_AND_THREE_ENV_PASS',
            container_id=CID, cycle=reg['cycle_sha256'], mode=mode,
            manifest_sha256='9'*64, source_zip_sha256=reg['source_zip_sha256'],
            consumer_released=True, original_native_source_cycle_authenticated=True,
            actual_three_environments_pre_and_post_passed=True)
        events = []
        def run(**kwargs):
            events.append('original-supervisor')
            return dict(status='F4_SUBSTAGE_ACTUAL_CLEAN_TERMINAL_NOT_COMMISSIONING', container_id=CID)
        def publish(*args, **kwargs):
            events.append('original-publisher')
            put(folder.parent/('host-'+mode)/'cycle-publication.json', receipt)
            return receipt
        for change in (patch.object(controller.profile, 'CONTROL', str(root)),
                patch.object(controller, 'normal_slot'), patch.object(controller.time, 'time', return_value=NOW),
                patch.object(controller.supervisor, 'lease'), patch.object(controller.worker, 'work_lease'),
                patch.object(controller.supervisor, 'run_one', side_effect=run),
                patch.object(controller.publication, 'publish', side_effect=publish),
                patch.object(controller.schedule, 'authenticate', return_value=None)):
            stack.enter_context(change)
        def args():
            return dict(source=source, command=['-I', '-c', 'fixture'],
                registration_pin=put(folder/'registration.json', reg), db=object(), shared=object(),
                activation=ACT, token=PIN, guard=lambda:events.append('guard'),
                charge=lambda key, value:events.append(('charge', key, value)),
                admit=lambda:None, whole_fit=modeled_fit(reg['source_zip_sha256'], reg['manifest_sha256']))
        yield root, folder, reg, receipt, events, args


class ControllerModelTests(unittest.TestCase):
    def test_original_supervisor_then_publisher_no_lease_settlement_or_updater(self):
        with model() as (_, folder, _, _, events, args):
            result = controller.execute(folder, **args())
            self.assertLess(events.index('original-supervisor'), events.index('original-publisher'))
            self.assertTrue(result['same_finite_worker_pending'])
            self.assertTrue(result['shared_work_pending'])
            self.assertFalse(result['updater_commissioned'])
            self.assertEqual(result['completed_ms'], NOW*1000)
            self.assertTrue((folder/'host-cycle-intent.json').is_file())

    def test_missing_full_cost_refuses_before_intent_or_native_start(self):
        with model() as (_, folder, reg, _, events, args):
            p = args();p['whole_fit']['terms']['controller_kernel_backoff']['qualified'] = False
            with self.assertRaises(Exception):controller.execute(folder, **p)
            self.assertNotIn('original-supervisor', events)
            self.assertFalse((folder/'host-cycle-intent.json').exists())

    def test_cost_input_manifest_or_source_mismatch_refused(self):
        for key in ('source_sha256', 'manifest_sha256'):
            with self.subTest(key=key), model() as (_, folder, _, _, events, args):
                p = args();p['whole_fit']['pins'][key] = '0'*64
                with self.assertRaises(Exception):controller.execute(folder, **p)
                self.assertNotIn('original-supervisor', events)

    def test_a_supplied_admission_boolean_is_not_permission(self):
        with model() as (_, folder, _, _, events, args):
            p = args();p['admit'] = lambda:True
            with self.assertRaisesRegex(QualificationError, 'RAISES_NOT_GREEN'):
                controller.execute(folder, **p)
            self.assertNotIn('original-supervisor', events)

    def test_no_implicit_second_invocation_after_success(self):
        with model() as (_, folder, _, _, events, args):
            p = args();controller.execute(folder, **p)
            with self.assertRaisesRegex(QualificationError, 'NO_AUTOMATIC_RETRY'):
                controller.execute(folder, **p)
            self.assertEqual(events.count('original-supervisor'), 1)

    def test_failed_supervisor_retains_failure_without_publication_or_retry(self):
        with model() as (_, folder, _, _, events, args):
            with patch.object(controller.supervisor, 'run_one', side_effect=RuntimeError('modeled failure')):
                with self.assertRaises(RuntimeError):controller.execute(folder, **args())
            self.assertNotIn('original-publisher', events)
            failure = json.loads((folder/'host-cycle-failure.json').read_bytes())
            self.assertTrue(failure['reservations_retained'])
            self.assertFalse(failure['automatic_rollback'])

    def test_scheduled_cannot_replace_real_canary_with_supplied_reference(self):
        with model('scheduled') as (_, folder, reg, _, events, args):
            reg.update(scheduled_trigger_reference={}, canary_publication_sha256='a'*64,
                canary_host_result_sha256='b'*64)
            with self.assertRaises((OSError, QualificationError)):
                controller.execute(folder, **args())
            self.assertNotIn('original-supervisor', events)


class PredecessorTests(unittest.TestCase):
    def values(self):
        canary = dict(status='F4_ACTUAL_SIX_FAMILY_CYCLE_PUBLICATION_AND_THREE_ENV_PASS',
            mode='canary', consumer_released=True, original_native_source_cycle_authenticated=True,
            actual_three_environments_pre_and_post_passed=True, manifest_sha256='a'*64,
            source_zip_sha256='b'*64, cycle='c'*64)
        scheduled = dict(mode='scheduled', manifest_sha256='a'*64, source_zip_sha256='b'*64,
            cycle_sha256='d'*64, canary_completed_ms=100, scheduled_not_before_ms=200)
        return canary, scheduled

    def test_own_accepted_manifest_and_distinct_scheduled_cycle(self):
        canary, scheduled = self.values()
        self.assertIsNone(controller.predecessors(canary, scheduled, now_ms=200))
        for key, value in (('manifest_sha256', 'e'*64), ('source_zip_sha256', 'e'*64),
                ('cycle_sha256', 'c'*64), ('scheduled_not_before_ms', 100),
                ('scheduled_not_before_ms', 201), ('scheduled_not_before_ms', True)):
            bad = deepcopy(scheduled);bad[key] = value
            with self.subTest(key=key, value=value), self.assertRaises(QualificationError):
                controller.predecessors(canary, bad, now_ms=200)


class DayWorkHandoffTests(unittest.TestCase):
    def setUp(self):
        from types import SimpleNamespace
        from tools.okx_overnight.n04_budget import costs
        self.db = sqlite3.connect(':memory:')
        self.addCleanup(self.db.close)
        self.db.execute('CREATE TABLE reservations(id TEXT,kind TEXT,cycle TEXT,item TEXT,'
            'state TEXT,reserved TEXT,actual TEXT)')
        self.initial = dict(daily_work_token='1'*64, cycle_sha256='2'*64,
            source_zip_sha256='3'*64)
        self.scheduled = dict(daily_work_token='4'*64, cycle_sha256='5'*64)
        self.shared = SimpleNamespace(db=self.db)
        self.limit = costs(cpu_millis=50000, wall_millis=180000, read_bytes=1024)
        self.actual = costs(cpu_millis=10000, wall_millis=20000, read_bytes=512)
        self.db.execute('INSERT INTO reservations VALUES(?,?,?,?,?,?,?)',
            ('1'*64, 'work', '2'*64, '3'*64, 'SETTLED',
                encoded(self.limit).decode(), encoded(self.actual).decode()))

    def test_day_work_settled_before_distinct_cycle_without_new_finite_worker(self):
        self.assertIsNone(controller.predecessor_work(self.shared, self.initial, self.scheduled))

    def test_pending_or_unknown_prior_work_cannot_handoff(self):
        for state in ('PENDING', 'UNKNOWN', 'OVERRUN'):
            self.db.execute('UPDATE reservations SET state=?', (state,))
            with self.subTest(state=state), self.assertRaises(QualificationError):
                controller.predecessor_work(self.shared, self.initial, self.scheduled)

    def test_one_day_work_cannot_be_relabelled_to_another_cycle(self):
        self.scheduled['daily_work_token'] = self.initial['daily_work_token']
        with self.assertRaises(QualificationError):
            controller.predecessor_work(self.shared, self.initial, self.scheduled)

    def test_missing_actual_foreign_cycle_or_overrun_refused(self):
        changes = (('actual', None), ('cycle', '6'*64), ('item', '7'*64),
            ('actual', encoded({**self.actual, 'cpu_millis': 50001}).decode()),
            ('actual', encoded({**self.actual, 'requests': 1}).decode()))
        for key, value in changes:
            old = self.db.execute('SELECT '+key+' FROM reservations').fetchone()[0]
            self.db.execute('UPDATE reservations SET '+key+'=?', (value,))
            with self.subTest(key=key, value=value), self.assertRaises(QualificationError):
                controller.predecessor_work(self.shared, self.initial, self.scheduled)
            self.db.execute('UPDATE reservations SET '+key+'=?', (old,))


if __name__ == '__main__':unittest.main()
