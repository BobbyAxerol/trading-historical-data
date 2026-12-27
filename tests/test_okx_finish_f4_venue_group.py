"""Pure orchestration/projection models, NOT native/source execution evidence."""
from copy import deepcopy
from contextlib import contextmanager,ExitStack
from dataclasses import replace
from decimal import Decimal
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_bars import RATIO_FIELDS
from loaders.okx_venue import METRICS
from tools.okx_overnight import f_finish_f4_acceptance as a,f_finish_f4_venue_group as g
from tools.okx_overnight.f_finish_f4_stage import reconcile_projected
from tools.okx_overnight.f_finish_f4_venue import VenueWire
from tools.okx_overnight.f_finish_f4_pauses import venue_series
from collectors.okx.venue_journal import VenueJournal
from tests.test_okx_finish_f4_provenance import captured
from tests.test_okx_finish_f4_acceptance import fixture,CYCLE,START,DAY

# Exact field-list MODEL only. Native tests must use the real Arrow schema.
COMMON=('symbol','venue','market','interval','base_currency','quote_currency','source','source_sha256',
    'known_time_basis','time','ingested_at','known_from_ms','expiry_ms','quality_flags')
BAR=COMMON+('open','high','low','close','volume','quote_volume','volume_native','volume_ccy',
    'taker_buy_base_volume','taker_buy_quote_volume','volume_unit','quote_volume_unit','volume_native_unit',
    'contract_type','number_of_trades')
METRIC=COMMON+METRICS+('open_interest_unit','open_interest_value_unit','metric_definition')


def values(kind):
    data=fixture(kind,split=True);value=a.reconcile(*data,guard=lambda:None)
    report=value['report'];report.update(status='F4_PRIVATE_ORIGINAL_NATIVE_RAW_CURRENT_GRID_PASS_NOT_RELEASE',
        original_native_value_audit_required=False,actual_wire_receipt_join_required=False,
        original_native_value_audit=dict(status='PRIVATE_PAGE_SOURCE_EXACT_AUDIT_PASS'),
        wire_journal=dict(binding=report['binding']))
    return data[0],value


def run_model(kinds=g.METRIC_KINDS,*,alter=None):
    prepared=[values(kind) for kind in kinds];windows=tuple(item[0] for item in prepared)
    source=[item[1] for item in prepared]
    if alter:alter(source)
    with patch.object(g.acceptance,'audit_venue',side_effect=source) as audit,\
            patch.object(g.projection,'fields',side_effect=lambda kind,scale:BAR if kind=='bars' else METRIC):
        output=g.audit_project(tuple(object() for w in windows),windows,wire=object(),cycle=CYCLE,
            deadline_ms=START+200*DAY,max_pages=3,guard=lambda:None,charge=lambda kind,size:None)
        return windows,output,audit


class VenueGroupTests(unittest.TestCase):
    def test_only_one_bar_or_all_four_metrics_never_partial_feature_join(self):
        for kinds in (('minute',),('daily',),g.METRIC_KINDS):
            windows=tuple(values(kind)[0] for kind in kinds);self.assertIn(g.group(windows)['kind'],('bars','metrics'))
        for kinds in (('open_interest',),g.METRIC_KINDS[:-1],tuple(reversed(g.METRIC_KINDS)),('minute','daily')):
            with self.subTest(kinds=kinds),self.assertRaisesRegex(QualificationError,'ALL_FOUR_NATIVE_METRICS'):
                g.group(tuple(values(kind)[0] for kind in kinds))

    def test_different_range_snapshot_or_native_dimensions_refuse_before_audit(self):
        windows=tuple(values(kind)[0] for kind in g.METRIC_KINDS)
        for fault in ('range','snapshot','coverage','listed'):
            altered=list(windows);original=altered[-1]
            if fault=='range':altered[-1]=replace(original,end_ms=original.end_ms+5*60000)
            elif fault=='snapshot':altered[-1]=replace(original,frontier=replace(original.frontier,snapshot_sha256='e'*64))
            elif fault=='coverage':altered[-1]=replace(original,frontier=replace(original.frontier,covered_from_ms=START-5*60000))
            else:altered[-1]=replace(original,frontier=replace(original.frontier,
                instrument=replace(original.frontier.instrument,listed_ms=START-40*DAY)))
            with self.subTest(fault=fault),self.assertRaises(QualificationError):g.group(tuple(altered))

    def test_individual_native_certificate_hashes_may_differ_but_group_is_bound_to_all(self):
        windows=tuple(values(kind)[0] for kind in g.METRIC_KINDS);first=g.group(windows)
        changed=windows[:-1]+(replace(windows[-1],frontier=replace(windows[-1].frontier,certificate_sha256='e'*64)),)
        self.assertNotEqual(first['group_sha256'],g.group(changed)['group_sha256'])

    def test_bars_reuse_exact_projection_base_quote_units_and_daily_profile(self):
        for kind,scale in (('minute',24),('daily',18)):
            with self.subTest(kind=kind):
                _,output,audit=run_model((kind,));self.assertEqual(audit.call_count,1)
                self.assertEqual(output['report']['group']['amount_scale'],scale)
                row=output['rows'][0];self.assertEqual(row['volume'],Decimal('.1'))
                self.assertEqual(row['volume_native'],Decimal('10'));self.assertEqual(row['quote_volume'],Decimal('300.1'))
                self.assertEqual(row['volume_native_unit'],'CONTRACTS');self.assertEqual(output['feature_provenance'],[])
                self.assertFalse(output['report']['consumer_released'])

    def test_metrics_join_contains_all_six_supported_values_and_exact_original_lineage(self):
        _,output,audit=run_model();self.assertEqual(audit.call_count,4)
        self.assertEqual(output['report']['native_rows'],4*output['report']['canonical_rows'])
        row=output['rows'][0];self.assertEqual(row['sum_open_interest'],Decimal('.1'))
        self.assertEqual(row['open_interest_contracts'],Decimal('10'))
        for field in RATIO_FIELDS.values():self.assertEqual(row[field],Decimal('1.05'))
        self.assertIsNone(row['sum_taker_long_short_vol_ratio'])
        self.assertEqual(set(output['feature_provenance'][0]['lineage']['feature_sources']),set(g.METRIC_FIELDS))
        self.assertTrue(output['report']['authenticated_public_overlap_required']);self.assertFalse(output['report']['updater_commissioned'])

    def test_any_native_wire_audit_missing_or_row_gap_stops_before_join(self):
        for fault in ('native','wire','binding','grid','identity','kind'):
            def alter(source):
                if fault in {'native','wire'}:source[-1]['report'][{'native':'original_native_value_audit_required',
                    'wire':'actual_wire_receipt_join_required'}[fault]]=True
                elif fault=='binding':source[-1]['report']['binding']='0'*64
                elif fault=='grid':source[-1]['rows'].pop()
                elif fault=='identity':source[-1]['rows'][0]['symbol']='BTC-USDT-SWAP'
                else:source[-1]['rows'][0]['series_kind']='open_interest'
            with self.subTest(fault=fault),self.assertRaises(QualificationError):run_model(alter=alter)

    def test_joint_metrics_overlap_does_not_erase_other_features_or_mask_real_revisions(self):
        windows,output,_=run_model();window=windows[0];old=deepcopy(output['rows'][:1])
        for row in output['rows']:row['source_sha256']='e'*64;row['ingested_at']+=1010
        result=reconcile_projected(window,output['rows'],old,
            validate=lambda row:g.projection.validate_row(row,'metrics'),guard=lambda:None)
        self.assertEqual(result['overlap_rows'],1)
        output['rows'][0]['count_long_short_ratio']+=Decimal('.01')
        with self.assertRaisesRegex(QualificationError,'REVISION'):
            reconcile_projected(window,output['rows'],old,
                validate=lambda row:g.projection.validate_row(row,'metrics'),guard=lambda:None)

    def test_floating_quantity_or_changed_feature_lineage_never_gets_accepted(self):
        def floating(source):source[0]['rows'][0]['volume']=.1
        with self.assertRaises((QualificationError,TypeError)):run_model(('minute',),alter=floating)
        original=g.projection.metrics_projection
        def tamper(rows):
            canonical,lineage=original(rows);lineage[0]['sha256']='0'*64;return canonical,lineage
        with patch.object(g.projection,'metrics_projection',side_effect=tamper):
            with self.assertRaisesRegex(QualificationError,'EXACT_NATIVE_FEATURE_LINEAGE'):run_model()

    def test_missing_journal_or_guard_failure_cannot_run_an_audit(self):
        window=values('minute')[0]
        with patch.object(g.acceptance,'audit_venue') as audit:
            with self.assertRaises(QualificationError):g.audit_project((),(window,),wire=object(),cycle=CYCLE,
                deadline_ms=START+DAY,max_pages=3,guard=lambda:None,charge=lambda *a:None)
            def stop():raise QualificationError('GENERATED_HOST_STOP')
            with self.assertRaisesRegex(QualificationError,'HOST_STOP'):g.audit_project((object(),),(window,),wire=object(),cycle=CYCLE,
                deadline_ms=START+DAY,max_pages=3,guard=stop,charge=lambda *a:None)
            self.assertFalse(audit.called)


@contextmanager
def capture_model():
    """Actual temp ORIGINAL empty SQLite/locks; stage/native codec MOCKED."""
    with captured('open_interest') as model,ExitStack() as contexts:
        windows=tuple(values(kind)[0] for kind in g.METRIC_KINDS)
        wire=VenueWire(venue_windows=windows,pauses=model.wire.pauses,ledger=model.meter,
            root=model.wire.root,cycle=CYCLE,clock_ms=lambda:model.now,guard=lambda n:None,
            growth=lambda:4096,transport=model.wire.transport)
        journals=tuple(contexts.enter_context(VenueJournal(wire.root.parent/('empty-'+kind),guard=lambda:None))
            for kind in g.METRIC_KINDS)
        def run():return g.capture_audit_project(journals,windows,wire=wire,cycle=CYCLE,deadline_ms=START+200*DAY,
            max_pages=3,guard=lambda:None,charge=lambda *a:None,emit=lambda v:None,
            now_ms=lambda:model.now,sleep=lambda s:None)
        yield model,journals,windows,wire,run


class CaptureGroupModels(unittest.TestCase):
    def test_all_features_complete_before_one_audit_join_no_additional_transport(self):
        with capture_model() as (model,journals,windows,wire,run),\
                patch('tools.okx_overnight.f_finish_f4_stage.stage',return_value=dict(status='F4_PRIVATE_BOUNDARY_REQUIRES_FULL_AUDIT')) as stage,\
                patch.object(g,'audit_project',return_value=dict(report=dict(consumer_released=False))) as audit:
            result=run();self.assertEqual(stage.call_count,4);self.assertEqual(audit.call_count,1)
            self.assertEqual(len(result['source_capture']),4);self.assertEqual(len(model.calls),2)

    def test_one_incomplete_feature_stops_group_before_partial_join_or_next_features(self):
        with capture_model() as (model,journals,windows,wire,run),\
                patch('tools.okx_overnight.f_finish_f4_stage.stage',side_effect=[
                    dict(status='F4_PRIVATE_BOUNDARY_REQUIRES_FULL_AUDIT'),dict(status='F4_PAGE_CAP_RETAINED_NOT_EOF')]) as stage,\
                patch.object(g,'audit_project') as audit:
            value=run();self.assertEqual(stage.call_count,2);self.assertFalse(audit.called)
            self.assertIsNone(value['rows']);self.assertFalse(value['report']['consumer_released'])
            self.assertEqual(len(model.calls),2)

    def test_last_feature_pause_blocks_every_stage_before_any_new_get(self):
        with capture_model() as (model,journals,windows,wire,run),\
                patch('tools.okx_overnight.f_finish_f4_stage.stage') as stage:
            wire.pauses.pause(venue_series(windows[-1]),cycle=CYCLE,evidence_sha256='e'*64,
                reason='NATIVE_SOURCE_REVISION',observed_ms=model.now,now_ms=model.now)
            with self.assertRaisesRegex(QualificationError,'STOPPED_ACROSS_ALL_CYCLES'):run()
            self.assertFalse(stage.called);self.assertEqual(len(model.calls),2)
            self.assertTrue(all(j.db.execute('SELECT count(*) FROM windows').fetchone()[0]==0 for j in journals))

    def test_closed_journal_or_wrong_phase_wire_cannot_start_acquisition(self):
        for fault in ('closed','wire'):
            with self.subTest(fault=fault),capture_model() as (model,journals,windows,wire,run),\
                    patch('tools.okx_overnight.f_finish_f4_stage.stage') as stage:
                if fault=='closed':journals[-1].lock.close()
                else:wire.cycle='e'*64
                with self.assertRaises(QualificationError):run()
                self.assertFalse(stage.called);self.assertEqual(len(model.calls),2)


if __name__=='__main__':unittest.main()
