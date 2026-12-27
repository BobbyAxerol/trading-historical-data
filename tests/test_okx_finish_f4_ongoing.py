"""Synthetic six-family commissioning content; NEVER actual host acceptance.

Only temporary SQLite and stdlib fixtures. No native imports/GET/container,
original runtime DB, source activation, permanent scheduler or certification.
"""
from contextlib import contextmanager
from dataclasses import FrozenInstanceError, replace
import hashlib
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_journal import encoded
from tools.okx_overnight import f_finish_f4_meter as dual
from tools.okx_overnight import f_finish_f4_ongoing as ongoing
from tools.okx_overnight.f_finish_f4_pauses import Registry, Series
from tools.okx_overnight.n04_budget import DailyLedger, DAY, SharedBackoff, costs

ACT = 'a' * 64; SCOPE = 'b' * 64; SOURCE = 'c' * 64; FINITE = 'd' * 64
CYCLE = 'e' * 64; REQUEST = 'f' * 64; NOW = DAY + 10000
SERIES = (
    Series('core', 'okx_core_history_v1', 'borrow', 'ETH'),
    Series('venue', 'okx_ohlcv_1m_v1', 'minute', 'ETH-USDT-SWAP'),
    Series('venue', 'okx_futures_metrics_5m_v1', 'open_interest', 'ETH-USDT-SWAP'),
    Series('venue', 'okx_daily_universe_v1', 'daily', 'ETH-USDT-SWAP'),
    Series('liquidity', 'okx_rfq_public_executions_v1', 'packages', 'ETH'),
    Series('liquidity', 'okx_nitro_market_history_v1', 'candles_1m', 'ETH-USDT_ETH-USDT-SWAP'))
WORK_LIMITS = dict(cpu_millis=100000, wall_millis=180000, read_bytes=1048576, output_bytes=1048576)
GET_LIMITS = dict(requests=1, response_bytes=2048)


def pin(body):
    raw = encoded(body)
    return ongoing.certificate(raw, expected_sha256=hashlib.sha256(raw).hexdigest(),
        activation=ACT, scope=SCOPE, source_sha256=SOURCE)


def body_for(shared):
    """Hashes here denote synthetic fixture evidence, not a real attestation."""
    datasets = [dict(dataset_id=dataset, **{key: hashlib.sha256(
        (dataset + key).encode()).hexdigest() for key in ongoing.PROOFS})
        for dataset in sorted(ongoing.ELIGIBLE)]
    return dict(schema=ongoing.SCHEMA, activation=ACT, scope_sha256=SCOPE,
        source_sha256=SOURCE, binding=shared.binding, policy_sha256=shared.policy,
        ledger_identity=ongoing.ledger_identity(shared), growth_baseline_sha256='1' * 64,
        commissioning_sha256='2' * 64, host_profile_sha256='3' * 64,
        finite_settlement_sha256='4' * 64, finite_worker_tokens=[FINITE],
        qualified_at_ms=NOW + 2, datasets=datasets,
        series=[[value.family, value.dataset, value.kind, value.identity] for value in SERIES])


@contextmanager
def fixture():
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory).resolve()
        with DailyLedger(root / 'shared.sqlite', binding=dual.binding(ACT, SCOPE),
                policy_digest=dual.policy(SCOPE), now_ms=NOW) as shared:
            registry = Registry(shared, activation=ACT, scope=SCOPE)
            shared.db.execute(dual.DDL)
            initial = shared.reserve(kind='get', cycle='5' * 64, item='6' * 64,
                limits=GET_LIMITS, now_ms=NOW)
            shared.settle(initial['token'], actual=dict(requests=1, response_bytes=128),
                growth_bytes=17, now_ms=NOW + 1)
            shared.db.execute('INSERT INTO f4_finite_links VALUES(?,?,?,?,?,?)',
                (initial['token'], FINITE, 0, 'RESPONSE_DEBITED', 0, 128))
            frozen = pin(body_for(shared))
            # Pure fixture callback: actual controller MUST supply real proof.
            auth = Mock(return_value=None)
            yield root, shared, registry, frozen, auth


def admission(shared, registry, frozen, auth, now=NOW + 2):
    return ongoing.Admission(shared, registry, frozen=frozen, authenticate=auth, now_ms=now)


class OngoingTests(unittest.TestCase):
    def test_certificate_pins_all_six_families_and_all_proof_references(self):
        with fixture() as (_, shared, _, frozen, _):
            self.assertEqual({item['dataset_id'] for item in frozen.document()['datasets']}, ongoing.ELIGIBLE)
            for mutate in (lambda b: b['datasets'].pop(), lambda b: b['series'].pop(),
                    lambda b: b['datasets'][0].pop('canary_sha256'),
                    lambda b: b['datasets'][0].update(dataset_id='okx_nonbook_history_v1'),
                    lambda b: b['series'].__setitem__(0,
                        ['core', 'okx_core_history_v1', 'bars', 'ETH-USDT']),
                    lambda b: b['series'].append(b['series'][0])):
                body = body_for(shared); mutate(body)
                with self.assertRaises(QualificationError): pin(body)
            raw = frozen.raw + b' '
            with self.assertRaises(QualificationError):
                ongoing.certificate(raw, expected_sha256=frozen.sha256,
                    activation=ACT, scope=SCOPE, source_sha256=SOURCE)
            with self.assertRaises(QualificationError):
                ongoing.certificate(frozen.raw, expected_sha256=frozen.sha256,
                    activation=ACT, scope=SCOPE, source_sha256='7' * 64)

    def test_certificate_copy_cannot_mutate_admission_and_construction_writes_nothing(self):
        with fixture() as (_, shared, registry, frozen, auth):
            copy = frozen.document(); copy['series'].clear()
            changes = shared.db.total_changes
            value = admission(shared, registry, frozen, auth)
            self.assertEqual(shared.db.total_changes, changes)
            self.assertEqual(len(value.frozen.document()['series']), 6)
            auth.assert_called_once_with(frozen, now_ms=NOW + 2, phase='admission')

    def test_actual_external_authentication_is_mandatory_not_a_generated_green_record(self):
        with fixture() as (_, shared, registry, frozen, auth):
            auth.side_effect = QualificationError('ACTUAL_KERNEL_OR_COMMISSIONING_PROOF_MISSING')
            with self.assertRaisesRegex(QualificationError, 'ACTUAL_KERNEL'):
                admission(shared, registry, frozen, auth)
            self.assertEqual(shared.db.execute('SELECT count(*) FROM reservations').fetchone()[0], 1)
            with self.assertRaises(QualificationError):
                admission(shared, registry, frozen, None)
            for green in (True, False, {'status': 'PASS'}):
                with self.subTest(green=green), self.assertRaises(QualificationError):
                    admission(shared, registry, frozen, Mock(return_value=green))

    def test_same_original_ledger_reused_beyond_finite_deadline_and_next_utc_day(self):
        with fixture() as (_, shared, registry, frozen, auth):
            later = 1000 * DAY + 10000
            value = admission(shared, registry, frozen, auth, later)
            work = value.reserve_work(cycle=CYCLE, limits=WORK_LIMITS, now_ms=later)
            terminal = Mock(return_value=None)
            value.settle_work(work, actual=dict(cpu_millis=10, wall_millis=1000),
                growth_bytes=20, now_ms=later + 1000, terminal_guard=terminal)
            terminal.assert_called_once_with(work, actual=encoded(costs(cpu_millis=10, wall_millis=1000)),
                growth_bytes=20, now_ms=later + 1000)
            next_value = admission(shared, registry, frozen, auth, later + DAY)
            next_work = next_value.reserve_work(cycle='7' * 64, limits=WORK_LIMITS, now_ms=later + DAY)
            self.assertEqual(next_work.day, work.day + 1)
            self.assertEqual(ongoing.ledger_identity(shared), frozen.document()['ledger_identity'])
            self.assertEqual(shared.totals(NOW // DAY)['requests'], 1)
            self.assertEqual(shared.db.execute('SELECT growth_highwater FROM meta').fetchone()[0], 20)

    def test_another_ledger_same_policy_is_not_a_new_daily_pool(self):
        with fixture() as (root, shared, registry, frozen, auth):
            with DailyLedger(root / 'new.sqlite', binding=shared.binding,
                    policy_digest=shared.policy, now_ms=NOW + 2) as other:
                other_registry = Registry(other, activation=ACT, scope=SCOPE)
                with self.assertRaisesRegex(QualificationError, 'SAME_SCOPE_SOURCE_LEDGER'):
                    admission(other, other_registry, frozen, auth)
                with self.assertRaises(QualificationError):
                    admission(shared, other_registry, frozen, auth)

    def test_finite_partial_unknown_or_mismatched_debits_block_without_reset(self):
        for state in ('RESERVED', 'ADMITTED', 'RESPONSE_INTENT', 'UNKNOWN'):
            with self.subTest(state=state), fixture() as (_, shared, registry, frozen, auth):
                shared.db.execute('UPDATE f4_finite_links SET state=?', (state,))
                with self.assertRaisesRegex(QualificationError, 'FINITE_LINK_RETAINED'):
                    admission(shared, registry, frozen, auth)
                self.assertEqual(shared.totals(NOW // DAY)['requests'], 1)
        with fixture() as (_, shared, registry, frozen, auth):
            shared.db.execute('UPDATE f4_finite_links SET response_bytes=129')
            with self.assertRaisesRegex(QualificationError, 'SETTLEMENT_MUST_MATCH'):
                admission(shared, registry, frozen, auth)

    def test_missing_link_table_never_recreated_and_trigger_not_accepted(self):
        for sql in ('DROP TABLE f4_finite_links',
                'CREATE TRIGGER foreign_link AFTER INSERT ON f4_finite_links BEGIN SELECT 1; END'):
            with self.subTest(sql=sql), fixture() as (_, shared, registry, frozen, auth):
                shared.db.execute(sql)
                changes = shared.db.total_changes
                with self.assertRaisesRegex(QualificationError, 'FINITE_LINK_SCHEMA'):
                    admission(shared, registry, frozen, auth)
                self.assertEqual(changes, shared.db.total_changes)

    def test_pending_finite_work_or_unknown_reservation_cannot_be_adopted(self):
        for kind in ('get', 'work'):
            with self.subTest(kind=kind), fixture() as (_, shared, registry, frozen, auth):
                shared.reserve(kind=kind, cycle=CYCLE, item=REQUEST,
                    limits=GET_LIMITS if kind == 'get' else WORK_LIMITS, now_ms=NOW + 2000)
                with self.assertRaisesRegex(QualificationError, 'PENDING_OR_FOREIGN'):
                    admission(shared, registry, frozen, auth, NOW + 2000)
                self.assertEqual(shared.db.execute("SELECT count(*) FROM reservations WHERE state='PENDING'").fetchone()[0], 1)
        with fixture() as (_, shared, registry, frozen, auth):
            shared.db.execute("UPDATE reservations SET state='UNKNOWN'")
            with self.assertRaises(QualificationError): admission(shared, registry, frozen, auth)

    def test_work_and_native_request_are_bound_to_source_scope_day_and_original_limits(self):
        with fixture() as (_, shared, registry, frozen, auth):
            value = admission(shared, registry, frozen, auth)
            work = value.reserve_work(cycle=CYCLE, limits=WORK_LIMITS, now_ms=NOW + 2000)
            for change in (dict(source_sha256='7' * 64), dict(certificate_sha256='7' * 64),
                    dict(day=work.day + 1), dict(cycle='7' * 64), dict(token='7' * 64),
                    dict(deadline_ms=work.deadline_ms + 1), dict(limits=encoded(costs(wall_millis=180001)))):
                with self.subTest(change=change), self.assertRaises(QualificationError):
                    value.request_ledger(replace(work, **change), series=SERIES[0],
                        request_sha256=REQUEST, now_ms=NOW + 2000)
            wire = value.request_ledger(work, series=SERIES[0], request_sha256=REQUEST, now_ms=NOW + 2000)
            with self.assertRaises(FrozenInstanceError): wire.request_sha256 = '7' * 64
            for kind, cycle, item in (('work', CYCLE, REQUEST), ('get', '7' * 64, REQUEST), ('get', CYCLE, '7' * 64)):
                with self.assertRaises(QualificationError):
                    wire.reserve(kind=kind, cycle=cycle, item=item, limits=GET_LIMITS, now_ms=NOW + 2000)
            for time in (work.deadline_ms, (work.day + 1) * DAY + 1000):
                with self.assertRaises(QualificationError):
                    wire.reserve(kind='get', cycle=CYCLE, item=REQUEST, limits=GET_LIMITS, now_ms=time)
            with self.assertRaisesRegex(QualificationError, 'EXACT_QUALIFIED_SERIES'):
                value.request_ledger(work, series=replace(SERIES[1], identity='BTC-USDT-SWAP'),
                    request_sha256=REQUEST, now_ms=NOW + 2000)

    def test_get_uses_same_daily_rate_backoff_two_attempt_and_growth_accounting(self):
        with fixture() as (_, shared, registry, frozen, auth):
            value = admission(shared, registry, frozen, auth)
            work = value.reserve_work(cycle=CYCLE, limits=WORK_LIMITS, now_ms=NOW + 2000)
            wire = value.request_ledger(work, series=SERIES[1], request_sha256=REQUEST, now_ms=NOW + 2000)
            first = wire.reserve(kind='get', cycle=CYCLE, item=REQUEST, limits=GET_LIMITS, now_ms=NOW + 2000)
            wire.defer_get(first['token'], observed_ms=NOW + 2001, until_ms=NOW + 7001,
                reason='HTTP_429', now_ms=NOW + 2001)
            wire.settle(first['token'], actual=dict(requests=1, response_bytes=321),
                growth_bytes=18, now_ms=NOW + 2001)
            with self.assertRaises(SharedBackoff):
                wire.reserve(kind='get', cycle=CYCLE, item=REQUEST, limits=GET_LIMITS, now_ms=NOW + 3010)
            second = wire.reserve(kind='get', cycle=CYCLE, item=REQUEST, limits=GET_LIMITS, now_ms=NOW + 7001)
            wire.settle(second['token'], actual=dict(requests=1, response_bytes=123),
                growth_bytes=19, now_ms=NOW + 7002)
            with self.assertRaisesRegex(QualificationError, 'TWO_GET_ATTEMPTS'):
                wire.reserve(kind='get', cycle=CYCLE, item=REQUEST, limits=GET_LIMITS, now_ms=NOW + 8011)
            self.assertEqual(shared.totals(work.day)['requests'], 3)
            self.assertEqual(shared.totals(work.day)['response_bytes'], 572)
            self.assertEqual(shared.db.execute('SELECT count(*) FROM f4_finite_links').fetchone()[0], 1)

    def test_all_six_actual_family_routes_share_one_work_and_one_daily_pool(self):
        with fixture() as (_, shared, registry, frozen, auth):
            value = admission(shared, registry, frozen, auth)
            work = value.reserve_work(cycle=CYCLE, limits=WORK_LIMITS, now_ms=NOW + 2000)
            tokens = []
            for ordinal, series in enumerate(SERIES):
                time = NOW + 2000 + ordinal * 1010
                request = hashlib.sha256(encoded([series.key(), time])).hexdigest()
                wire = value.request_ledger(work, series=series, request_sha256=request, now_ms=time)
                get = wire.reserve(kind='get', cycle=CYCLE, item=request, limits=GET_LIMITS, now_ms=time)
                wire.settle(get['token'], actual=dict(requests=1, response_bytes=50),
                    growth_bytes=17, now_ms=time + 1)
                tokens.append(get['token'])
            self.assertEqual(len(set(tokens)), 6)
            self.assertEqual(shared.totals(work.day)['requests'], 7)
            self.assertEqual(shared.db.execute("SELECT count(*) FROM reservations WHERE kind='work'").fetchone()[0], 1)
            self.assertEqual(shared.db.execute('SELECT count(*) FROM f4_finite_links').fetchone()[0], 1)

    def test_original_cumulative_growth_stop_does_not_reset_on_new_day(self):
        with fixture() as (_, shared, registry, frozen, auth):
            shared.db.execute('UPDATE meta SET growth_highwater=?', (32 * 1024**3 - 1024,))
            later = NOW + DAY
            value = admission(shared, registry, frozen, auth, later)
            with self.assertRaisesRegex(QualificationError, 'CUMULATIVE32GIB'):
                value.reserve_work(cycle=CYCLE, limits=WORK_LIMITS, now_ms=later)
            self.assertEqual(shared.db.execute('SELECT count(*) FROM reservations').fetchone()[0], 1)

    def test_pause_stops_future_get_not_settlement_of_already_consumed_response(self):
        with fixture() as (_, shared, registry, frozen, auth):
            value = admission(shared, registry, frozen, auth)
            work = value.reserve_work(cycle=CYCLE, limits=WORK_LIMITS, now_ms=NOW + 2000)
            wire = value.request_ledger(work, series=SERIES[0], request_sha256=REQUEST, now_ms=NOW + 2000)
            first = wire.reserve(kind='get', cycle=CYCLE, item=REQUEST, limits=GET_LIMITS, now_ms=NOW + 2000)
            registry.pause(SERIES[0], cycle=CYCLE, evidence_sha256='7' * 64,
                reason='PUBLIC_OVERLAP_REVISION', observed_ms=NOW + 2001, now_ms=NOW + 2001)
            wire.settle(first['token'], actual=dict(requests=1, response_bytes=111),
                growth_bytes=17, now_ms=NOW + 2002)
            with self.assertRaisesRegex(QualificationError, 'SERIES_STOPPED'):
                wire.reserve(kind='get', cycle=CYCLE, item=REQUEST, limits=GET_LIMITS, now_ms=NOW + 3010)

    def test_post_reservation_host_failure_retains_pending_no_automatic_retry(self):
        with fixture() as (_, shared, registry, frozen, auth):
            value = admission(shared, registry, frozen, auth)
            work = value.reserve_work(cycle=CYCLE, limits=WORK_LIMITS, now_ms=NOW + 2000)
            wire = value.request_ledger(work, series=SERIES[1], request_sha256=REQUEST, now_ms=NOW + 2000)
            def real_guard(_frozen, *, now_ms, phase):
                if phase == 'get_reserved': raise QualificationError('ACTUAL_PROFILE_CHANGED')
            auth.side_effect = real_guard
            with self.assertRaisesRegex(QualificationError, 'ACTUAL_PROFILE_CHANGED'):
                wire.reserve(kind='get', cycle=CYCLE, item=REQUEST, limits=GET_LIMITS, now_ms=NOW + 2000)
            self.assertEqual(shared.db.execute("SELECT count(*) FROM reservations WHERE kind='get' AND state='PENDING'").fetchone()[0], 1)
            with self.assertRaisesRegex(QualificationError, 'PENDING_OR_FOREIGN'):
                wire.reserve(kind='get', cycle=CYCLE, item=REQUEST, limits=GET_LIMITS, now_ms=NOW + 3010)

    def test_work_settlement_requires_actual_terminal_guard_and_no_unknown_get(self):
        with fixture() as (_, shared, registry, frozen, auth):
            value = admission(shared, registry, frozen, auth)
            work = value.reserve_work(cycle=CYCLE, limits=WORK_LIMITS, now_ms=NOW + 2000)
            terminal = Mock(side_effect=QualificationError('ACTUAL_CONTAINER_NOT_TERMINAL'))
            changes = shared.db.total_changes
            with self.assertRaisesRegex(QualificationError, 'NOT_TERMINAL'):
                value.settle_work(work, actual=dict(cpu_millis=1), growth_bytes=17,
                    now_ms=NOW + 3000, terminal_guard=terminal)
            terminal.assert_called_once_with(work, actual=encoded(costs(cpu_millis=1, wall_millis=1000)),
                growth_bytes=17, now_ms=NOW + 3000)
            self.assertEqual(changes, shared.db.total_changes)
            self.assertEqual(shared.db.execute('SELECT state FROM reservations WHERE id=?', (work.token,)).fetchone()[0], 'PENDING')
            expected = encoded(costs(cpu_millis=1, wall_millis=1000))
            def actual_proof(original, *, actual, growth_bytes, now_ms):
                if (original, actual, growth_bytes, now_ms) != (work, expected, 17, NOW + 3000):
                    raise QualificationError('TERMINAL_ACCOUNTING_PROOF_MISMATCH')
            for mismatch in (dict(actual=dict(cpu_millis=2)), dict(growth_bytes=18), dict(now_ms=NOW + 3001)):
                args = dict(actual=dict(cpu_millis=1), growth_bytes=17, now_ms=NOW + 3000)
                args.update(mismatch)
                with self.subTest(mismatch=mismatch), self.assertRaisesRegex(QualificationError, 'PROOF_MISMATCH'):
                    value.settle_work(work, terminal_guard=actual_proof, **args)
                self.assertEqual(changes, shared.db.total_changes)
            for invalid_growth in (True, 1.0, '17', -1, 2**63):
                terminal = Mock(return_value=None)
                with self.subTest(growth=invalid_growth), self.assertRaises(QualificationError):
                    value.settle_work(work, actual=dict(cpu_millis=1), growth_bytes=invalid_growth,
                        now_ms=NOW + 3000, terminal_guard=terminal)
                terminal.assert_not_called()
                self.assertEqual(changes, shared.db.total_changes)
            wire = value.request_ledger(work, series=SERIES[0], request_sha256=REQUEST, now_ms=NOW + 3000)
            wire.reserve(kind='get', cycle=CYCLE, item=REQUEST, limits=GET_LIMITS, now_ms=NOW + 3000)
            terminal = Mock(return_value=None)
            with self.assertRaisesRegex(QualificationError, 'NO_UNKNOWN_GET'):
                value.settle_work(work, actual=dict(cpu_millis=1), growth_bytes=17,
                    now_ms=NOW + 4000, terminal_guard=terminal)
            terminal.assert_not_called()

    def test_expired_work_overrun_is_durably_debited_before_reporting_failure(self):
        with fixture() as (_, shared, registry, frozen, auth):
            value = admission(shared, registry, frozen, auth)
            work = value.reserve_work(cycle=CYCLE, limits=WORK_LIMITS, now_ms=NOW + 2000)
            end = work.started_ms + WORK_LIMITS['wall_millis'] + 1
            terminal = Mock(return_value=None)
            with self.assertRaisesRegex(QualificationError, 'ACTUAL_COST_EXCEEDS'):
                value.settle_work(work, actual=dict(cpu_millis=123), growth_bytes=19,
                    now_ms=end, terminal_guard=terminal)
            exact = encoded(costs(cpu_millis=123, wall_millis=180001))
            terminal.assert_called_once_with(work, actual=exact, growth_bytes=19, now_ms=end)
            row = shared.db.execute('SELECT state,actual FROM reservations WHERE id=?', (work.token,)).fetchone()
            self.assertEqual(row['state'], 'OVERRUN_STOP')
            self.assertEqual(row['actual'], exact.decode())
            self.assertEqual(shared.db.execute('SELECT growth_highwater FROM meta').fetchone()[0], 19)


if __name__ == '__main__': unittest.main()
