"""Pure generation/source joins, not actual runtime or commissioning proof."""
from copy import deepcopy
import os
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import f4gap_runtime as runtime, f4gap_authority as a
from tools.okx_overnight import f4gap_probe as probe, f4r_context as context
from tests.test_okx_f4gap import observations, NOW
from tools.okx_overnight import f_finish_f4_consumer as consumer


class SourceJoinTests(unittest.TestCase):
    def test_old_empty_retained_and_recent_complete_proof_is_not_release(self):
        records=observations(old_empty=True);proof=probe.source_proof(records,now_ms=NOW)
        self.assertEqual(runtime.checked_proof(proof,records,now_ms=NOW),proof)
        self.assertEqual(len(proof['old_source_empty_streams']),20)
        self.assertFalse(proof['consumer_released'])

    def test_stale_clock_cannot_choose_a_new_local_end_or_silently_reprobe(self):
        records=observations();proof=probe.source_proof(records,now_ms=NOW)
        with self.assertRaisesRegex(QualificationError,'NO_CLOCK_RESET'):
            runtime.checked_proof(proof,records,now_ms=NOW+40*60000)

    def test_missing_or_rewritten_source_observation_not_accepted_by_aggregate_pass(self):
        records=observations();proof=probe.source_proof(records,now_ms=NOW)
        changed=deepcopy(records);changed[0]['timestamps_ms'].pop(1)
        for values in (changed,records[:-1]):
            with self.assertRaises(QualificationError):runtime.checked_proof(proof,values,now_ms=NOW)

    def test_new_stage_does_not_reuse_old_root_token_or_native_pair(self):
        for name,pair in ((context.GAP_NAME,('native-54-2g','native-55-1g')),
                (context.GAP_CORRECTED_NAME,('native-56-2g','native-57-1g'))):
            with self.subTest(name=name),patch.dict(os.environ,{context.KEY:name}):
                value=context.context()
                self.assertEqual(value['root'],context.CONTROL/a.ROOT_NAME)
                self.assertEqual(value['stage_name'],'f4-stage-8')
                self.assertEqual(value['native_pair'],pair)
                self.assertEqual(value['deadline'],1795330800)
                self.assertEqual(context.authority_module(name),a)
                self.assertEqual(context.stage_pattern(),'f4-stage-[1-8]')
                self.assertEqual(len(context.allocation_stages()),8)
                self.assertNotEqual(value['worker_token'],a.parent.WORKER_TOKEN)

    def test_total_price_contains_probe_without_refunding_or_double_settling(self):
        for key in a.PREP:self.assertEqual(a.PRICING_PREP[key],a.PREP[key]+a.PROBE[key])
        self.assertEqual(a.CAPS['cpu_millis'],a.RETAINED['cpu_millis']+a.NEW['cpu_millis'])
        self.assertEqual(a.CAPS['read_bytes'],a.RETAINED['read_bytes']+a.NEW['read_bytes'])

    def test_installed_reader_must_expose_both_intervals_and_unresolved_gap(self):
        gap=dict(start_ms=20,end_ms=40,source_disposition='SOURCE_UNRESOLVED',eof=False)
        quality=dict(historical_gaps={'ETH-USDT-SWAP':gap},source_history_complete=False)
        body=dict(quality=quality)
        value=dict(source_history_complete=False,continuous_between_intervals=False,
            source_disposition='SOURCE_UNRESOLVED_BETWEEN_ACCEPTED_INTERVALS',quality=quality,
            intervals=[dict(start_ms=10,end_ms=20,expected=2,observed=2,missing=0),
                dict(start_ms=40,end_ms=60,expected=4,observed=4,missing=0)])
        from unittest.mock import Mock
        reader=Mock();reader.coverage.return_value=value
        self.assertEqual(consumer.gap_coverage(reader,body,'ETH-USDT-SWAP')['gap'],gap)
        for change in (dict(source_history_complete=True),dict(continuous_between_intervals=True),
                dict(intervals=[dict(start_ms=10,end_ms=60,expected=10,observed=6,missing=4)])):
            reader.coverage.return_value=dict(value,**change)
            with self.assertRaises(ValueError):consumer.gap_coverage(reader,body,'ETH-USDT-SWAP')

    def test_unchanged_release_needs_no_new_coverage_api(self):
        self.assertIsNone(consumer.gap_coverage(object(),dict(quality={}), 'ETH-USDT-SWAP'))

    def test_gap_alert_is_not_full_history_pass(self):
        from tools.okx_overnight import f_finish_f4_operations as operations
        beat=operations.heartbeat(activation='a'*64,scope='b'*64,source_sha256='c'*64,
            cycle='d'*64,mode='venue',phase='SCHEDULED_COMPLETE_WITH_SOURCE_GAPS',
            manifest_sha256='e'*64,observed_ms=NOW,last_progress_ms=NOW,
            requests=0,response_bytes=0,pending_rows=0,paused_series=0)
        payload=operations.discord_payload(beat,reason='COMMISSIONING_TEST')
        self.assertIn('source_history_complete=false',payload['content'])
        self.assertFalse(beat['data_complete']);self.assertEqual(payload['allowed_mentions'],dict(parse=[]))

    def test_gap_phase_is_typed_and_shared_by_protected_commissioning(self):
        from tools.okx_overnight import f_finish_f4_operations as operations
        self.assertEqual(operations.scheduled_phase(),'SCHEDULED_COMPLETE')
        self.assertEqual(operations.scheduled_phase(historical_gaps=True),'SCHEDULED_COMPLETE_WITH_SOURCE_GAPS')
        with self.assertRaises(QualificationError):operations.scheduled_phase(historical_gaps=1)

    def test_documented_gap_heartbeat_joins_the_same_complete_proof_graph(self):
        from tests import test_okx_finish_f4_operations as fixture
        beat=fixture.heartbeat(phase='SCHEDULED_COMPLETE_WITH_SOURCE_GAPS')
        with patch.object(fixture,'heartbeat',return_value=beat):body,documents=fixture.fixture()
        value=fixture.ops.commissioning_bindings(fixture.frozen(body),documents=documents)
        self.assertFalse(value['commissioned']);self.assertFalse(value['permanent_updater'])

    def test_protected_foreman_stops_external_repin_before_database_or_pointer_write(self):
        from tools.okx_overnight import f4_production18_install as root, f4full_anchor as anchor
        from unittest.mock import Mock
        for name in context.GAP_CONTEXTS:
            read=Mock()
            with self.subTest(name=name),patch.object(root,'CONTEXT',dict(name=name)),\
                    patch.object(root.os,'getuid',return_value=0),\
                    patch.object(root.os,'geteuid',return_value=0),\
                    patch.object(anchor,'enabled',return_value=True),patch.object(root,'_database') as database:
                with self.assertRaisesRegex(QualificationError,'NO_AUTOMATIC_READ_REPIN'):
                    root._metadata_transition({}, {}, b'foreign metadata',read_anchor=read)
                database.assert_not_called();read.assert_not_called()
