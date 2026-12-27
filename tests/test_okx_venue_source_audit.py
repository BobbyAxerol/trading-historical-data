import copy
from dataclasses import asdict
import hashlib
import json
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_bars import DAY, MINUTE, Instrument
from collectors.okx.venue_journal import Request, encoded
from collectors.okx.venue_source_audit import (audit_quarantine, compare_native_minute,
                                             decimal_fits, rest_replacement_plan)

STAMP = 1609459200000


def fixture():
    instrument = Instrument('ETH-USDT', 'SPOT', 'ETH', 'USDT', listed_ms=STAMP + 2 * DAY)
    request = Request('daily', asdict(instrument), STAMP - DAY, STAMP + 5 * DAY)
    canonical = encoded(asdict(request)).decode()
    binding = hashlib.sha256(canonical.encode()).hexdigest()
    rows = [[str(STAMP + i * DAY), '10', '12', '9', '11', '2', '21', '21', '1'] for i in (2, 1, 0)]
    response = encoded(dict(code='0', data=rows)).decode()
    raw = encoded(dict(binding=binding, cursor=None, observed_at_ms=STAMP + 5 * DAY, response=response))
    pin = hashlib.sha256(raw).hexdigest()
    evidence = dict(status='QUARANTINED_WHOLE_SERIES_SOURCE_LISTING_CONFLICT', binding=binding,
        request=asdict(request), series=encoded(['daily', 'ETH-USDT']).decode(), cursor_unchanged=None,
        committed_pages_unchanged=0, pending_ordinal=0, raw_path=f'{binding}/page-000000.json',
        raw_sha256=pin, source_response_sha256=hashlib.sha256(response.encode()).hexdigest(),
        source_rows=3, conflicting_rows=2, first_conflict_ms=STAMP, last_conflict_ms=STAMP + DAY,
        listed_ms=instrument.listed_ms, consumer_released=False, cursor_advanced=False,
        validation_profile='daily-v2-amount18')
    state = dict(binding=binding, request=canonical, series=evidence['series'], cursor=None, pages=0)
    return evidence, raw, state, (binding, 0, pin)


class SourceAuditTests(unittest.TestCase):
    def test_source_probe_is_exact24_finite_nonbook_requests(self):
        from tools.okx_venue_source_probe import plans
        evidence, *_ = fixture()
        quarantines = []
        for symbol in ('BTC-USDT', 'ETH-USDT', 'BTC-USD-261225', 'ETH-USD-261225',
                       'BTC-USD-270326', 'ETH-USD-270326'):
            q = copy.deepcopy(evidence)
            q['request']['instrument']['inst_id'] = symbol
            q['request']['instrument']['inst_type'] = 'SPOT' if symbol.endswith('USDT') else 'FUTURES'
            quarantines.append(q)
        result = plans(quarantines)
        self.assertEqual(len(result), 24)
        self.assertEqual(sum(r['kind'] == 'registry' for r in result), 3)
        self.assertTrue(all(r['params']['limit'] == '3' for r in result if r['kind'] != 'registry'))
        self.assertTrue(all(r['path'] in {'/api/v5/public/instruments', '/api/v5/market/history-candles'} for r in result))

    def test_whole_quarantine_valid_but_never_accepted(self):
        args = fixture()
        before = copy.deepcopy(args)
        result = audit_quarantine(*args)
        self.assertEqual(result['conflicting_rows'], 2)
        self.assertFalse(result['accepted'])
        self.assertFalse(result['cursor_advanced'])
        self.assertEqual(args, before)

    def test_state_cursor_raw_hash_and_count_tampering_rejected(self):
        for key, value in [('cursor_unchanged', '1'), ('raw_sha256', '0' * 64),
                           ('conflicting_rows', 1), ('source_response_sha256', '0' * 64),
                           ('raw_path', '../page.json'), ('consumer_released', True),
                           ('validation_profile', 'unknown')]:
            with self.subTest(key=key):
                evidence, *rest = fixture()
                evidence[key] = value
                with self.assertRaises(QualificationError):
                    audit_quarantine(evidence, *rest)

    def test_other_quality_error_cannot_hide_behind_listing(self):
        evidence, raw, state, pending = fixture()
        doc = json.loads(raw)
        envelope = json.loads(doc['response'])
        envelope['data'][-1][2] = '1'  # invalid high on a pre-listing row
        doc['response'] = encoded(envelope).decode()
        raw = encoded(doc)
        evidence['raw_sha256'] = hashlib.sha256(raw).hexdigest()
        evidence['source_response_sha256'] = hashlib.sha256(doc['response'].encode()).hexdigest()
        pending = (pending[0], 0, evidence['raw_sha256'])
        with self.assertRaisesRegex(QualificationError, 'OKX_INVALID_OHLC'):
            audit_quarantine(evidence, raw, state, pending)

    def test_decimal_fits_without_rounding_or_context_precision(self):
        self.assertTrue(decimal_fits('100000000000000.000000000000000000', 18))
        self.assertFalse(decimal_fits('100000000000000', 24))
        self.assertTrue(decimal_fits('1.2300000000000000000000000', 18))
        self.assertFalse(decimal_fits('0.0000000000000000001', 18))
        self.assertFalse(decimal_fits('100000000000000000000', 18))
        self.assertTrue(decimal_fits('0.000000000000000000000000000000', 18))
        self.assertFalse(decimal_fits('9.9e100', 18))

    def test_native_replacement_records_missing_and_export_artifacts(self):
        instrument = Instrument('BTC-USDT-SWAP', 'SWAP', 'BTC', 'USDT')
        native = [str(STAMP), '30066.4', '30069', '30022.1', '30028.8', '22959', '229.59', '6899999.1', '1']
        archive = dict(zip(('open_time', 'open', 'high', 'low', 'close', 'vol', 'vol_ccy', 'vol_quote', 'confirm'), native))
        archive.update(instrument_name=instrument.inst_id, open='30066.400000000001455192',
                       vol_ccy='None', vol_quote='None')
        result = compare_native_minute(archive, native, instrument,
            observed_ms=STAMP + MINUTE, source_sha256='1' * 64)
        self.assertEqual(result['missing_archive_fields'], ['vol_ccy', 'vol_quote'])
        self.assertEqual(set(result['exact_field_differences']), {'open'})
        self.assertEqual(result['native_base_volume'], '229.59')
        self.assertEqual(result['native_quote_volume'], '6899999.1')
        self.assertFalse(result['hybrid_join_allowed'])

    def test_replacement_wrong_time_id_and_missing_native_volume_rejected(self):
        instrument = Instrument('ETH-USDT-SWAP', 'SWAP', 'ETH', 'USDT')
        native = [str(STAMP), '10', '12', '9', '11', '2', '0.2', '2.1', '1']
        archive = dict(zip(('open_time', 'open', 'high', 'low', 'close', 'vol', 'vol_ccy', 'vol_quote', 'confirm'), native))
        archive['instrument_name'] = instrument.inst_id
        for key, value in [('instrument_name', 'BTC-USDT-SWAP'), ('open_time', str(STAMP + MINUTE))]:
            with self.subTest(key=key):
                changed = dict(archive, **{key: value})
                with self.assertRaises(QualificationError):
                    compare_native_minute(changed, native, instrument,
                        observed_ms=STAMP + MINUTE, source_sha256='1' * 64)
        native[6] = 'None'
        with self.assertRaises(QualificationError):
            compare_native_minute(archive, native, instrument,
                observed_ms=STAMP + MINUTE, source_sha256='1' * 64)

    def test_rest_cost_is_lower_bound_not_full_history_proof_or_authority(self):
        result = rest_replacement_plan('BTC-USDT-SWAP', start_ms=STAMP,
            end_ms=STAMP + 31 * DAY, request_cap=584)
        self.assertEqual(result['optimistic_minimum_requests'], 149)
        self.assertTrue(result['fits_optimistic_request_count'])
        self.assertFalse(result['fetch_authorized'])
        self.assertFalse(result['full_interval_proved'])
        self.assertFalse(rest_replacement_plan('ETH-USDT-SWAP', start_ms=STAMP,
            end_ms=STAMP + 3 * 365 * DAY, request_cap=584)['fits_optimistic_request_count'])


if __name__ == '__main__':
    unittest.main()
