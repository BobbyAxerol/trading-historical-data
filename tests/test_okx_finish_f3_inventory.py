"""Generated interval metadata, not actual payload or listing proof."""
from copy import deepcopy
import unittest

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import f_finish_f3_inventory as p


def core():
    def series(start):
        return dict(kind='index',identity='ETH-USD',bar='1m',acquisition_status='REQUEST_BOUNDARY_REACHED',
            coverage_basis='EXACT_REQUESTED_WINDOW',start_ms=start,end_ms=start+2*p.MINUTE,
            first_event_ms=start,last_event_ms=start+p.MINUTE,rows=2,
            parts=[dict(min_ms=start,max_ms=start+p.MINUTE,rows=2)])
    return dict(status='PASS',contract='hmd-okx-core-history-v1',consumer_released=True,
        reference_policy=dict(instrument='ETH-USD',bar='1m',publication_lag_ms=0,
            availability='MODELED_CONFIRMED_BAR_CLOSE_NOT_OBSERVED_PUBLICATION'),
        native_selection=dict(policy=p.POLICY,identity_basis=p.IDENTITY_BASIS,
            historical_factor_vintages=False,book_snapshot_sha256=p.BOOK),
        series=[series(10*p.MINUTE),series(20*p.MINUTE)])


class InventoryTests(unittest.TestCase):
    def test_closed_bar_asof_shift_and_gap_remain_explicit(self):
        value=core();before=deepcopy(value);r=p.reference_support(value)
        self.assertEqual(r['intervals'][0]['asof_start_ms'],11*p.MINUTE)
        self.assertEqual(r['intervals'][0]['asof_end_ms'],13*p.MINUTE)
        self.assertEqual(r['unsupported_between_ms'],[13*p.MINUTE,21*p.MINUTE])
        self.assertFalse(r['future_bootstrap_allowed']);self.assertFalse(r['physical_payload_checked'])
        self.assertFalse(r['consumer_released']);self.assertEqual(value,before)

    def test_metadata_complete_does_not_certify_payload(self):
        r=p.reference_support(core())
        self.assertIn('NOT_PAYLOAD_OR_H07_ACCEPTANCE',r['status'])
        self.assertEqual(sum(v['rows'] for v in r['intervals']),4)

    def test_missing_duplicate_or_false_whole_interval_refused(self):
        for change in (lambda v:v['series'].pop(),lambda v:v['series'].append(deepcopy(v['series'][0])),
            lambda v:v['series'][0].update(rows=3),lambda v:v['series'][0].update(acquisition_status='PAGE_BUDGET_REACHED'),
            lambda v:v['series'][0]['parts'][0].update(min_ms=11*p.MINUTE),
            lambda v:v['series'][0]['parts'][0].update(rows=1)):
            value=core();change(value)
            with self.subTest(change=change),self.assertRaises(QualificationError):p.reference_support(value)

    def test_no_current_price_or_factor_or_book_repin_substitute(self):
        for change in (lambda v:v['reference_policy'].update(instrument='ETH-USDT'),
            lambda v:v['reference_policy'].update(publication_lag_ms=1),
            lambda v:v['native_selection'].update(historical_factor_vintages=True),
            lambda v:v['native_selection'].update(book_snapshot_sha256='0'*64),
            lambda v:v.update(consumer_released=False)):
            value=core();change(value)
            with self.subTest(change=change),self.assertRaises(QualificationError):p.reference_support(value)


if __name__=='__main__':unittest.main()
