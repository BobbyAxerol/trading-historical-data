"""Pure exact tail contracts, no Arrow/Parquet execution or public source."""
from copy import deepcopy
from decimal import Decimal
import tempfile
from pathlib import Path
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import f_finish_f4_canonical as c
from tools.okx_overnight.f_finish_f4_venue_group import METRIC_KINDS
from tests.test_okx_finish_f4_venue_group import run_model,BAR,METRIC


def tail(kind='minute'):
    windows,value,_=run_model((kind,) if kind in {'minute','daily'} else METRIC_KINDS)
    return windows,[row for row in value['rows'] if row['time']>=windows[0].frontier.certified_end_ms]


class CanonicalTailContracts(unittest.TestCase):
    def valid(self,windows,rows):
        with patch.object(c.projection,'fields',side_effect=lambda kind,scale:BAR if kind=='bars' else METRIC):
            return c.validate_tail(windows,rows)

    def test_exact_native_grid_and_daily18_vs_minute_metrics24(self):
        for kind,scale in (('minute',24),('daily',18),('open_interest',24)):
            with self.subTest(kind=kind):
                windows,rows=tail(kind);shape=self.valid(windows,rows)
                self.assertEqual(shape['amount_scale'],scale);self.assertGreater(len(rows),0)

    def test_overlap_duplicate_gap_order_or_wrong_product_refuses_before_native_io(self):
        for fault in ('overlap','duplicate','gap','order','symbol','base','interval','field'):
            windows,rows=tail()
            if fault=='overlap':rows[0]['time']=windows[0].start_ms
            elif fault=='duplicate':rows[-1]=rows[0]
            elif fault=='gap':rows.pop()
            elif fault=='order':rows.reverse()
            else:rows[0][{'field':'UNDECLARED'}.get(fault,fault)]='WRONG'
            with self.subTest(fault=fault),self.assertRaises((QualificationError,ValueError)):
                self.valid(windows,rows)

    def test_empty_or_301_rows_never_silently_shards_a_widened_window(self):
        windows,rows=tail()
        for values in ([],rows*301):
            with self.assertRaises(QualificationError):self.valid(windows,values)

    def test_float_quantity_partial_metric_or_unqualified_taker_never_casts(self):
        for field,value in (('sum_open_interest',.1),('count_long_short_ratio',None),
                ('sum_taker_long_short_vol_ratio',Decimal('1'))):
            windows,rows=tail('open_interest');rows[0][field]=value
            with self.subTest(field=field),self.assertRaises((QualificationError,ValueError)):
                self.valid(windows,rows)

    def test_guard_runs_before_validation_native_import_or_path_creation(self):
        windows,rows=tail();calls=[]
        def guard():calls.append('guard');raise QualificationError('GENERATED_STOP')
        with tempfile.TemporaryDirectory() as folder,patch.object(c,'validate_tail') as validate:
            with self.assertRaisesRegex(QualificationError,'GENERATED_STOP'):
                c.write_tail(Path(folder).resolve(),'tail/part-00000000.parquet',windows,rows,
                    guard=guard,charge=lambda *a:None)
            self.assertFalse(validate.called);self.assertEqual(list(Path(folder).iterdir()),[])


if __name__=='__main__':unittest.main()
