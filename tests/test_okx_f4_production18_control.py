"""Generated arithmetic only, never actual admission or commissioning."""
import unittest
import ast
from pathlib import Path
from unittest.mock import patch
from collectors.okx.catalog import QualificationError
from tools.okx_overnight import f4_production18_control as c
from tests.test_okx_finish_f4_venue import frontier


class ControlTests(unittest.TestCase):
    def test_explicit_profile_pair_is_shared_not_latest_green_discovery(self):
        root=Path('/generated/packet')
        self.assertEqual(c.native_profile_paths(root),dict(
            finite=str(root/c.NATIVE.name),ongoing=str(root/c.LOWER.name)))
        with patch.object(c,'NATIVE',root/'native-7-2g'),\
                patch.object(c,'LOWER',root/'native-8-1g'):
            self.assertEqual(c.native_profile_paths(root),dict(
                finite='/generated/packet/native-7-2g',ongoing='/generated/packet/native-8-1g'))

    def test_discord_uses_original_private_runtime_not_payload_volume(self):
        expected=c.packet.activation.RUNTIME/'secrets/discord-webhook'
        self.assertEqual(c.discord_secret_path(),expected)
        value=c.discord_child_code(dict(source_path='/source.zip',source_zip_sha256='a'*64),
            dict(content='F4',allowed_mentions=dict(parse=[])))
        self.assertIn(repr(str(expected)),value)
        self.assertNotIn(str(c.packet.activation.PHYSICAL/'secrets/discord-webhook'),value)

    def test_each_work_is_half_of_original_inclusive_two_cycle_price(self):
        value=c.work_limits(dict(cpu_millis=4000000,read_bytes=40*c.GIB,
            output_bytes=2*c.GIB,wall_millis=4000000))
        self.assertEqual(value['cpu_millis'],2000000)
        self.assertEqual(value['read_bytes'],20*c.GIB)
        self.assertEqual(value['requests'],0)
        self.assertEqual(value['response_bytes'],0)

    def test_no_zero_tiny_or_larger_than_original_day_work(self):
        for value in (dict(cpu_millis=0,read_bytes=0,output_bytes=0,wall_millis=0),
                dict(cpu_millis=20000000,read_bytes=40*c.GIB,output_bytes=2*c.GIB,wall_millis=4000000)):
            with self.assertRaises(QualificationError):c.work_limits(value)

    def test_individually_fitting_halves_cannot_exceed_one_shared_day(self):
        with self.assertRaisesRegex(QualificationError,'ALL_CYCLES_SHARE'):
            c.work_limits(dict(cpu_millis=4000000,read_bytes=40*c.GIB,
                output_bytes=2*c.GIB,wall_millis=20000000))

    def test_utc_work_leases_use_named_asymmetric_phase_prices_not_total_divisor(self):
        from tests.test_okx_f4_utc_admission import UTCAdmission
        value=UTCAdmission();value.setUp()
        for mode in ('canary','scheduled'):
            actual=c.work_limits(value.price,split_utc=True,transactions=value.contract,mode=mode)
            for key in ('cpu_millis','read_bytes','output_bytes','wall_millis'):
                self.assertEqual(actual[key],value.contract['cycles'][mode][key])
            self.assertEqual(actual['requests'],0)  # Wire reserves GET separately.
        with self.assertRaises(Exception):c.work_limits(value.price,split_utc=True)

    def test_utc_snapshot_uses_actual_charges_once_without_ledger_writes(self):
        from tests.test_okx_f4_utc_admission import UTCAdmission
        value=UTCAdmission();value.setUp()
        state=dict(caps=dict(c.daily.CAPS),charged=value.charged,pending_reservations=0,stop_reason=None)
        config=dict(activation_binding='a'*64,scope_sha256='b'*64,utc_transaction_contract_version=1)
        costs=dict(terms=value.terms,pins=value.pins,transactions=value.contract)
        with patch.object(c,'CONTEXT',dict(name=c.f4r_context.SPLIT_CONTEXTS[-1])),\
                patch.object(c,'now_ms',return_value=value.clock),\
                patch.object(c,'DEADLINE',value.deadline//1000),\
                patch.object(c.daily,'read_status',return_value=state) as read:
            actual=c.admission_snapshot(costs,config)
        self.assertEqual(actual['daily_remaining'],value.remaining)
        self.assertEqual(actual['utc_day_plan']['current_day_charged'],value.charged)
        self.assertEqual(read.call_count,1)

    def test_pending_work_or_stop_cannot_be_hidden_by_a_preparation_forecast(self):
        from tests.test_okx_f4_utc_admission import UTCAdmission
        value=UTCAdmission();value.setUp()
        for pending,reason in ((1,None),(0,'STOP')):
            state=dict(caps=c.daily.CAPS,charged=value.charged,
                pending_reservations=pending,stop_reason=reason)
            with patch.object(c,'CONTEXT',dict(name=c.f4r_context.SPLIT_CONTEXTS[-1])),\
                    patch.object(c.daily,'read_status',return_value=state),\
                    self.assertRaisesRegex(Exception,'QUIESCENT_SHARED_LEDGER'):
                c.admission_snapshot(dict(terms=value.terms,pins=value.pins,
                    transactions=value.contract),dict(activation_binding='a'*64,scope_sha256='b'*64,
                        utc_transaction_contract_version=1))

    def test_original_window_request_object_maps_to_exact_venue_series(self):
        from tools.okx_overnight.f_finish_f4_venue import next_window,DAY,MINUTE
        windows=[next_window(frontier(kind),now_ms=frontier().certified_end_ms+DAY+2*MINUTE)
            .document() for kind in ('minute','daily','open_interest')]
        proof=dict(core_profiles=[dict(kind='index',identity='ETH-USD')])
        rows=c.series_from_plan(dict(venue_windows=windows),proof)
        self.assertEqual({v[1] for v in rows},c.ongoing.ELIGIBLE)
        self.assertEqual(len(rows),7)
        self.assertIn(['venue','okx_ohlcv_1m_v1','minute','BTC-USDT-SWAP'],rows)
        self.assertIn(['liquidity','okx_nitro_market_history_v1','candles_1Dutc',c.runtime.cycle.SPREAD],rows)

    def test_missing_family_or_undeclared_core_cannot_be_certified(self):
        with self.assertRaises(QualificationError):
            c.series_from_plan(dict(venue_windows=[]),dict(core_profiles=[]))
        with self.assertRaises(QualificationError):
            c.series_from_plan(dict(venue_windows=[]),
                dict(core_profiles=[dict(kind='mark',identity='NEW-USD')]))

    def test_discord_child_source_is_bounded_and_never_embeds_secret_value(self):
        value=c.discord_child_code(dict(source_path='/source.zip',source_zip_sha256='a'*64),
            dict(content='F4',allowed_mentions=dict(parse=[])))
        ast.parse(value)
        self.assertIn('RLIMIT_CPU,(3,4)',value)
        self.assertIn('n<=67108864',value)
        self.assertIn('measured()\ntry:',value)
        self.assertIn('SECRET_REDACTED',value)
        self.assertNotIn('https://',value)
        self.assertEqual(value.count('send_discord_message(url,'),1)


if __name__=='__main__':unittest.main()
