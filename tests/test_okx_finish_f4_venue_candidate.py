"""Generated projection/public/native MODELS, real temp dual-ledger stops.

No actual SDK/native/provider/kernel/user/publication gate is claimed.
"""
from contextlib import contextmanager
from copy import deepcopy
from decimal import Decimal
import hashlib
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError,strict_json
from tools.okx_overnight import f_finish_f4_venue_candidate as c
from tools.okx_overnight import f_finish_f4_venue_group as g
from tools.okx_overnight.f_finish_f4_pauses import TABLE,venue_series
from tools.okx_overnight.f_finish_f4_venue import VenueWire
from tools.okx_overnight.f_finish_f4_provenance import join_venue_receipts
from tests.test_okx_finish_f4_provenance import captured
from tests.test_okx_finish_f4_acceptance import CYCLE
from tests.test_okx_finish_f4_venue_group import run_model


@contextmanager
def fixture(kind='minute'):
    first='open_interest' if kind=='metrics' else kind
    with captured(first) as model:
        windows,current,_=run_model(g.METRIC_KINDS if kind=='metrics' else (kind,))
        wire=VenueWire(venue_windows=windows,pauses=model.wire.pauses,ledger=model.meter,
            root=model.wire.root,cycle=CYCLE,clock_ms=lambda:model.now,guard=lambda n:None,
            growth=lambda:4096,transport=model.wire.transport)
        actual_first_join=join_venue_receipts(windows[0],model.records,wire=wire,cycle=CYCLE)
        # All extra feature source/SDK audits are explicitly MOCKED here. The
        # first feature's actual generated retained-wire receipt clocks are
        # copied as a shape MODEL; matching-native tests must audit all four.
        for report in current['source_reports']:report['wire_journal']=deepcopy(actual_first_join)
        public=dict(rows=deepcopy([r for r in current['rows'] if r['time']<windows[0].frontier.certified_end_ms]),
            certificates=[dict(explicit_modeled_certificate=True)],physical=dict(explicit_modeled_sdk=True),
            report=dict(status='F4_ORIGINAL_PUBLIC_SDK_FROZEN_OVERLAP_NOT_CANDIDATE_ACCEPTANCE',
                group_sha256=g.group(windows)['group_sha256'],snapshot_sha256=windows[0].frontier.snapshot_sha256))
        def run(**changes):
            args=dict(wire=wire,cycle=CYCLE,guard=lambda:None,charge=lambda *a:None);args.update(changes)
            return c.reconcile(current,public,windows,**args)
        yield model,wire,windows,current,public,run


class CandidateOverlapModels(unittest.TestCase):
    def test_exact_economic_causal_overlap_only_changes_acquisition_and_never_gets(self):
        for kind in ('minute','daily','metrics'):
            with self.subTest(kind=kind),fixture(kind) as (model,wire,windows,current,public,run),\
                    patch.object(wire,'get',side_effect=AssertionError('NO_GET')) as get:
                before=model.shared.totals(model.now//86400000)
                for row in current['rows']:row['source_sha256']='e'*64;row['ingested_at']+=1010
                result=run();self.assertGreater(result['new_rows'],0);self.assertGreater(result['overlap_rows'],0)
                self.assertFalse(result['consumer_released']);self.assertFalse(get.called)
                self.assertEqual(model.shared.totals(model.now//86400000),before)
                self.assertEqual(model.shared.db.execute('SELECT count(*) FROM '+TABLE).fetchone()[0],0)

    def test_exact_changed_public_value_stops_whole_group_with_original_observation_in_one_commit(self):
        for kind,field in (('minute','close'),('metrics','count_long_short_ratio')):
            with self.subTest(kind=kind),fixture(kind) as (model,wire,windows,current,public,run):
                current['rows'][0][field]+=Decimal('.01');before=len(model.calls)
                with self.assertRaisesRegex(QualificationError,c.REVISION):run()
                rows=model.shared.db.execute('SELECT * FROM '+TABLE).fetchall()
                self.assertEqual(len(rows),len(windows));self.assertEqual(len(model.calls),before)
                self.assertEqual(len({row['evidence_json'] for row in rows}),1)
                proof=strict_json(rows[0]['evidence_json']);self.assertEqual(proof['changes'][0]['fields'],[field])
                original=max(attempt['received_ms'] for report in current['source_reports']
                    for attempt in report['wire_journal']['attempts'])
                self.assertTrue(all(row['observed_ms']==original<model.now for row in rows))
                for window in windows:
                    with self.assertRaisesRegex(QualificationError,'STOPPED_ACROSS_ALL_CYCLES'):
                        wire.pauses.assert_open(venue_series(window),now_ms=model.now+86400000)

    def test_missing_native_wire_receipt_clock_does_not_fabricate_revision_proof(self):
        with fixture() as (model,wire,windows,current,public,run):
            current['rows'][0]['close']+=Decimal('.01');current['source_reports'][0]['wire_journal']['attempts']=[]
            with self.assertRaisesRegex(QualificationError,'ORIGINAL_AUDITED_WIRE_OBSERVATIONS'):run()
            self.assertEqual(model.shared.db.execute('SELECT count(*) FROM '+TABLE).fetchone()[0],0)

    def test_public_gap_or_invalid_native_value_is_not_classified_as_exchange_revision(self):
        for fault in ('public_gap','native_gap','float'):
            with self.subTest(fault=fault),fixture() as (model,wire,windows,current,public,run):
                if fault=='public_gap':public['rows'].pop()
                elif fault=='native_gap':current['rows'].pop()
                else:current['rows'][0]['volume']=.1
                with self.assertRaises((QualificationError,ValueError)):run()
                self.assertEqual(model.shared.db.execute('SELECT count(*) FROM '+TABLE).fetchone()[0],0)

    def test_failed_source_public_snapshot_or_group_context_cannot_reconcile(self):
        for fault in ('source','public','snapshot','group'):
            with self.subTest(fault=fault),fixture() as (model,wire,windows,current,public,run):
                if fault=='source':current['report']['full_source_and_wire_audits_performed']=False
                elif fault=='public':public['report']['status']='NOT_ORIGINAL_PUBLIC_SDK'
                elif fault=='snapshot':public['report']['snapshot_sha256']='e'*64
                else:public['report']['group_sha256']='e'*64
                with self.assertRaisesRegex(QualificationError,'ORIGINAL_SOURCE_AND_FROZEN_PUBLIC'):run()
                self.assertEqual(model.shared.db.execute('SELECT count(*) FROM '+TABLE).fetchone()[0],0)

    def test_shared_stop_evidence_size_cap_is_not_silently_widened(self):
        with fixture() as (model,wire,windows,current,public,run):
            current['rows'][0]['close']+=Decimal('.01')
            for report in current['source_reports']:report['wire_journal']['MODEL_OVERSIZE']='x'*65537
            with self.assertRaisesRegex(QualificationError,'BOUNDED_CANONICAL_INLINE'):run()
            self.assertEqual(model.shared.db.execute('SELECT count(*) FROM '+TABLE).fetchone()[0],0)


if __name__=='__main__':unittest.main()
