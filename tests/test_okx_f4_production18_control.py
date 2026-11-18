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
