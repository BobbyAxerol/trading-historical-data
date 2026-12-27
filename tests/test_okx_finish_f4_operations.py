"""Pure generated contracts, NOT actual operations/Discord/commissioning proof."""
from copy import deepcopy
import hashlib
import json
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_journal import encoded
from tools.okx_overnight import f_finish_f4_meter as dual
from tools.okx_overnight import f_finish_f4_ongoing as ongoing
from tools.okx_overnight import f_finish_f4_operations as ops
from tools.okx_overnight import n04_budget, n2_services

ACT, SCOPE, SOURCE = 'a'*64, 'b'*64, 'c'*64


def heartbeat(**changes):
    args = dict(activation=ACT, scope=SCOPE, source_sha256=SOURCE,
        cycle='e'*64, mode='eth-rest', phase='SCHEDULED_COMPLETE',
        manifest_sha256='f'*64, observed_ms=100000, last_progress_ms=99000,
        requests=10, response_bytes=10000, pending_rows=0, paused_series=0)
    args.update(changes)
    return ops.heartbeat(**args)


def fixture():
    """All evidence is synthetic bytes; no host, process, ledger or network IO."""
    documents = {}
    def add(value):
        raw = encoded(value)
        digest = hashlib.sha256(raw).hexdigest()
        documents[digest] = raw
        return digest
    def publication(mode, cycle, cid, previous, manifest):
        return dict(status=ops.PUBLICATION, mode=mode, cycle=cycle,
            container_id=cid, source_zip_sha256=SOURCE,
            previous_manifest_sha256=previous, manifest_sha256=manifest,
            original_native_source_cycle_authenticated=True,
            actual_three_environments_pre_and_post_passed=True,
            consumer_released=True, updater_commissioned=False,
            shared_work_settlement_required=True, whole_f4_settlement_required=True)
    canary = add(publication('canary', '1'*64, '2'*64, '3'*64, '4'*64))
    scheduled = add(publication('scheduled', 'e'*64, '5'*64, '4'*64, 'f'*64))
    beat = add(heartbeat())
    alert = add(dict(schema=ops.DELIVERY_SCHEMA, status='DELIVERED',
        provider='discord-webhook', reason='COMMISSIONING_TEST',
        heartbeat_sha256=beat, source_sha256=SOURCE, cycle='e'*64,
        payload_sha256=hashlib.sha256(encoded(ops.discord_payload(heartbeat(),
            reason='COMMISSIONING_TEST'))).hexdigest()))
    datasets = []
    for dataset in sorted(ongoing.ELIGIBLE):
        row = dict(dataset_id=dataset, canary_sha256=canary,
            scheduled_cycle_sha256=scheduled, heartbeat_sha256=beat, alert_sha256=alert)
        for key in ongoing.PROOFS-set(row):
            row[key] = add(dict(synthetic_fixture_only=True, dataset_id=dataset, kind=key))
        datasets.append(row)
    members = [
        ['core', 'okx_core_history_v1', 'borrow', 'ETH'],
        ['venue', 'okx_ohlcv_1m_v1', 'minute', 'ETH-USDT-SWAP'],
        ['venue', 'okx_futures_metrics_5m_v1', 'open_interest', 'ETH-USDT-SWAP'],
        ['venue', 'okx_daily_universe_v1', 'daily', 'ETH-USDT-SWAP'],
        ['liquidity', 'okx_rfq_public_executions_v1', 'packages', 'ETH'],
        ['liquidity', 'okx_nitro_market_history_v1', 'candles_1m', 'ETH-USDT_ETH-USDT-SWAP']]
    body = dict(schema=ongoing.SCHEMA, activation=ACT, scope_sha256=SCOPE,
        source_sha256=SOURCE, binding=dual.binding(ACT, SCOPE), policy_sha256=dual.policy(SCOPE),
        ledger_identity=dict(path=ops.LEDGER, device=1, inode=2),
        finite_worker_tokens=['d'*64], qualified_at_ms=100001, datasets=datasets, series=members)
    for key in ('growth_baseline_sha256', 'commissioning_sha256',
            'host_profile_sha256', 'finite_settlement_sha256'):
        body[key] = add(dict(synthetic_fixture_only=True, kind=key))
    return body, documents


def frozen(body):
    raw = encoded(body)
    return ongoing.certificate(raw, expected_sha256=hashlib.sha256(raw).hexdigest(),
        activation=ACT, scope=SCOPE, source_sha256=SOURCE)


def replace_proof(body, documents, field, mutate):
    old = body['datasets'][0][field]
    value = json.loads(documents.pop(old)); mutate(value)
    raw = encoded(value); pin = hashlib.sha256(raw).hexdigest(); documents[pin] = raw
    for row in body['datasets']:
        row[field] = pin


class OperationsTests(unittest.TestCase):
    def test_exact_six_approved_names_and_calendars_no_install_or_new_slice(self):
        value = ops.descriptors(); old = n2_services.descriptors()
        self.assertEqual(set(value['files']), set(old['files']))
        self.assertEqual(value['persistent_file_count'], 6)
        self.assertEqual(value['additional_persistent_slice_files'], 0)
        self.assertFalse(value['commissioned']); self.assertFalse(value['permanent_updater'])
        for mode in n2_services.MODES:
            name = '/etc/systemd/system/' + n2_services.name(mode)
            self.assertEqual(value['files'][name+'.timer'], old['files'][name+'.timer'])
            unit = value['files'][name+'.service']
            self.assertIn(ops.CONTROL+'/accepted.json', unit)
            self.assertIn('ReadWritePaths='+ops.STATE, unit)
            self.assertNotIn(n2_services.STATE, unit)
            self.assertIn('PrivateNetwork=yes', unit)
            self.assertIn('RestrictAddressFamilies=AF_UNIX', unit)
            self.assertNotIn('ExecStartPre=', unit)

    def test_descriptors_preserve_shared_caps_and_original_ledger(self):
        value = ops.descriptors()
        self.assertEqual(value['shared_daily_caps'], n04_budget.CAPS)
        self.assertEqual(value['shared_growth_cap_bytes'], n04_budget.GROWTH_CAP)
        self.assertEqual(value['worker_profiles'], n2_services.descriptors()['worker_profiles'])
        self.assertEqual(value['original_shared_ledger_path'], ops.STATE+'/f4-shared/ledger.sqlite')
        value['shared_daily_caps']['requests'] = 0
        self.assertEqual(ops.descriptors()['shared_daily_caps']['requests'], 3000)

    def test_fresh_heartbeat_cannot_certify_data_or_process_liveness(self):
        value = ops.assess(heartbeat(), now_ms=100002)
        self.assertEqual(value['status'], 'FRESH_PROGRESS_NOT_LIVENESS_OR_DATA_ACCEPTANCE')
        self.assertFalse(value['data_complete']); self.assertFalse(value['commissioned'])
        self.assertEqual(ops.assess(heartbeat(), now_ms=99999)['status'], 'FUTURE_CLOCK_BLOCKED')
        self.assertEqual(ops.assess(heartbeat(), now_ms=220001)['status'], 'STALE_HEARTBEAT')
        self.assertEqual(ops.assess(heartbeat(phase='STOPPED_ERROR'), now_ms=100002)['status'],
            'STOPPED_RETAINED')

    def test_heartbeat_strict_clock_types_modes_counts_and_no_extra_green_or_secrets(self):
        for changes in (dict(observed_ms=True), dict(requests=-1), dict(requests=2**63),
                dict(last_progress_ms=100001), dict(mode='all'), dict(phase='PASS')):
            with self.subTest(changes=changes), self.assertRaises(QualificationError):
                heartbeat(**changes)
        for key, value in (('url', 'secret'), ('data_complete', True), ('commissioned', True)):
            beat = heartbeat(); beat[key] = value
            with self.subTest(key=key), self.assertRaises(QualificationError): ops.checked_heartbeat(beat)

    def test_fixed_safe_discord_payload_no_delivery_or_mentions(self):
        payload = ops.discord_payload(heartbeat(), reason='COMMISSIONING_TEST')
        self.assertEqual(payload['allowed_mentions'], dict(parse=[]))
        self.assertLess(len(payload['content']), 1900)
        self.assertNotIn('DELIVERED', payload['content'])
        self.assertNotIn(SOURCE, payload['content'])
        for reason in ('https://discord.com/api/webhooks/secret', '@everyone', 'PASS'):
            with self.assertRaises(QualificationError):
                ops.discord_payload(heartbeat(), reason=reason)

    def test_complete_generated_graph_is_explicitly_not_actual_commissioning(self):
        body, documents = fixture()
        value = ops.commissioning_bindings(frozen(body), documents=documents)
        self.assertEqual(value['proof_count'], len(documents))
        self.assertEqual(value['manifest_sha256'], 'f'*64)
        for key in ('actual_collection_attested', 'actual_scheduled_trigger_attested',
                'actual_discord_delivery_attested', 'actual_dual_settlement_attested',
                'commissioned', 'permanent_updater'):
            self.assertIs(value[key], False)

    def test_missing_or_mutated_proof_or_orphan_hash_is_rejected(self):
        body, documents = fixture()
        for change in ('missing', 'mutated', 'orphan'):
            values = deepcopy(documents); first = next(iter(values))
            if change == 'missing': values.pop(first)
            elif change == 'mutated': values[first] += b' '
            else: values['9'*64] = b'{}'
            with self.subTest(change=change), self.assertRaises(QualificationError):
                ops.commissioning_bindings(frozen(body), documents=values)

    def test_no_fresh_n2_or_day_ledger_path(self):
        body, documents = fixture()
        body['ledger_identity']['path'] = n2_services.STATE+'/new-day.sqlite'
        with self.assertRaisesRegex(QualificationError, 'SAME_ORIGINAL_F4_LEDGER'):
            ops.commissioning_bindings(frozen(body), documents=documents)

    def test_scheduled_cycle_must_be_distinct_and_chain_exact_own_cas(self):
        for field, value in (('mode', 'canary'), ('source_zip_sha256', '9'*64),
                ('previous_manifest_sha256', '9'*64), ('container_id', '2'*64),
                ('cycle', '1'*64), ('actual_three_environments_pre_and_post_passed', False),
                ('status', 'N204_NATIVE_CANARY_PASS')):
            body, documents = fixture()
            replace_proof(body, documents, 'scheduled_cycle_sha256',
                lambda proof: proof.update({field: value}))
            with self.subTest(field=field), self.assertRaises(QualificationError):
                ops.commissioning_bindings(frozen(body), documents=documents)

    def test_heartbeat_and_alert_bind_to_exact_qualified_scope_and_payload(self):
        for changes in (dict(pending_rows=1), dict(paused_series=1), dict(cycle='9'*64),
                dict(activation='9'*64), dict(phase='RUNNING')):
            body, documents = fixture()
            replace_proof(body, documents, 'heartbeat_sha256', lambda proof: proof.update(changes))
            with self.subTest(changes=changes), self.assertRaises(QualificationError):
                ops.commissioning_bindings(frozen(body), documents=documents)
        for changes in (dict(status='PASS'), dict(payload_sha256='9'*64),
                dict(provider='console'), dict(secret='forbidden')):
            body, documents = fixture()
            replace_proof(body, documents, 'alert_sha256', lambda proof: proof.update(changes))
            with self.subTest(changes=changes), self.assertRaises(QualificationError):
                ops.commissioning_bindings(frozen(body), documents=documents)


if __name__ == '__main__': unittest.main()
