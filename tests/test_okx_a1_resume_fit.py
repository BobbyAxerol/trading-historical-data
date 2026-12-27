"""Pure unit-aware fit arithmetic, never production acceptance."""
from copy import deepcopy
import unittest

from tools.okx_overnight.a1_resume_fit import fit, GIB


def fixture():
    groups = {str(i): dict(rows=330760, parquet_bytes=20867060) for i in range(8)}
    measurements = {k: dict(part=dict(rows=33076, bytes=2086706),
        measured=dict(status='MEASUREMENT_ONLY_NOT_ACCEPTANCE', source_rows=33076, source_parts=1,
            source_part_read_bytes=6260118, ingest_cpu_seconds=5.9, finalize_cpu_seconds=2.2,
            finalize_read_bytes=12024600, read_charged_bytes=19000000, canonical_payload_bytes=2336140),
        components=dict(complete_physical_rows=33076, physical_input_bytes=2086706,
            ingest_other_read_bytes=0)) for k in groups}
    return dict(bound=dict(groups=groups, artifacts=[dict(receipt_signature=[1,1,100,1,1]) for _ in range(248)]),
        measurements=measurements, database_sizes={k: 7352320 for k in groups}, already_cpu=31000,
        already_reads=GIB, allocated=dict(temp_bytes=16*GIB, output_bytes=256*1024**2),
        clone_bytes=6*GIB, verification_reads=22*GIB, controller_read_reserve=8*GIB,
        pipeline_temp_cap=104*GIB, caps=dict(cpu_seconds=110000, read_bytes=256*GIB,
            temp_bytes=128*GIB, output_bytes=24*GIB))


class FitTests(unittest.TestCase):
    def test_whole_physical_bytes_are_not_scaled_by_sample_rows(self):
        args = fixture(); result = fit(**args)
        self.assertEqual(result['physical_source_bytes'], 8*20867060)
        self.assertEqual(result['blocking_resources'], [])
        self.assertEqual(result['estimated_totals']['temp_bytes'], 121*GIB)
        self.assertFalse(result['spill_completion_guaranteed'])
        self.assertFalse(result['source_accepted'])

    def test_no_refund_of_spent_cpu(self):
        a = fit(**fixture()); args = fixture(); args['already_cpu'] += 500
        b = fit(**args)
        self.assertEqual(b['estimated_totals']['cpu_seconds']-a['estimated_totals']['cpu_seconds'], 500)

    def test_each_real_total_cap_blocks(self):
        for key in ('cpu_seconds','read_bytes','temp_bytes','output_bytes'):
            with self.subTest(key=key):
                args = fixture(); args['caps'][key] = 1
                self.assertIn(key, fit(**args)['blocking_resources'])

    def test_durable_db_requires_spill_headroom(self):
        args = fixture(); args['pipeline_temp_cap'] = 32*GIB
        self.assertIn('durable_db_plus_spill_headroom', fit(**args)['blocking_resources'])

    def test_partial_row_group_rejected(self):
        args = fixture(); args['measurements']['0']['measured']['source_rows'] = 1743
        with self.assertRaises(Exception): fit(**args)

    def test_nonfinite_costs_rejected(self):
        for key in ('ingest_cpu_seconds', 'finalize_cpu_seconds','finalize_read_bytes',
                'read_charged_bytes','canonical_payload_bytes'):
            with self.subTest(key=key):
                args = fixture(); args['measurements']['0']['measured'][key] = float('nan')
                with self.assertRaises(Exception): fit(**args)

    def test_no_mutation_of_old_measurements(self):
        args = fixture(); before = deepcopy(args); fit(**args); self.assertEqual(args, before)

    def test_prefix_reduces_only_future_ingest_not_spent_costs_or_final_sort(self):
        args = fixture()
        args['bound']['artifacts'] = [dict(group=str(i//31), rows=10000 if i%31<30 else 30760,
            receipt_signature=[1,1,100,1,1]) for i in range(248)]
        whole = fit(**args)
        args['prefix_rows'] = 10000; args['already_cpu'] += 50
        remaining = fit(**args)
        expected_delta = 50-2*5.9*10000/33076
        self.assertAlmostEqual(remaining['estimated_totals']['cpu_seconds']
            -whole['estimated_totals']['cpu_seconds'], expected_delta)
        self.assertEqual(remaining['remaining_ingest_rows_by_group']['0'], 320760)
        self.assertEqual(remaining['estimated_totals']['read_bytes'], whole['estimated_totals']['read_bytes'])


if __name__ == '__main__': unittest.main()
