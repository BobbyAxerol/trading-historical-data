"""Actual TEMP native codec+original dual-ledger joins; matching image ONLY.

Transport is generated and kernel/admission is not exercised. These tests
qualify codec/source wiring only, not a real provider/profile/public release.
Written now; execution requires the ordinary admitted build slot, never a
stdlib/model substitute or a bypass while A1 owns that slot.
"""
from contextlib import contextmanager,ExitStack
from decimal import Decimal
import unittest
from unittest.mock import patch

from collectors.okx.venue_daily_v2 import VenueJournalDailyV2
from collectors.okx.venue_journal import VenueJournal
from collectors.okx.venue_native_rest import NativeMinuteJournal
from loaders.okx_venue import expected_schema
from tools.okx_overnight import f_finish_f4_venue_group as g
from tools.okx_overnight.f_finish_f4_venue import VenueWire
from tests.test_okx_finish_f4_acceptance import fixture,CYCLE,START,DAY
from tests.test_okx_finish_f4_provenance import captured

DEADLINE=START+200*DAY


@contextmanager
def native_group(kinds,*,count=8,closed_steps=20):
    with captured(kinds[0],count=count,closed_steps=closed_steps) as model,ExitStack() as contexts:
        prepared=[fixture(kind,split=True,count=count,closed_steps=closed_steps) for kind in kinds]
        windows=tuple(item[0] for item in prepared)
        wire=VenueWire(venue_windows=windows,pauses=model.wire.pauses,ledger=model.meter,
            root=model.wire.root,cycle=CYCLE,clock_ms=lambda:model.now,
            guard=lambda n:None,growth=lambda:4096,transport=model.wire.transport)
        journals=[]
        for ordinal,(window,state,records,current) in enumerate(prepared):
            kind=window.frontier.kind
            cls=NativeMinuteJournal if kind=='minute' else VenueJournalDailyV2 if kind=='daily' else VenueJournal
            journal=contexts.enter_context(cls(wire.root.parent/('journal-'+kind),guard=lambda:None))
            binding=journal.window(window.request())
            for record in records:
                doc=g.acceptance.strict_json(record['raw'])
                if ordinal==0:
                    # captured already fsynced these ORIGINAL responses.
                    body=doc['response'].encode();observed=doc['observed_at_ms']
                else:
                    model.now+=1010;model.body=doc['response'].encode()
                    value=wire.get(window.request().path,window.request().params(doc['cursor']))
                    body=value['raw'];observed=value['receipt']['observed_at_ms']
                journal.ingest(binding,body,observed_ms=observed)
            with journal.db:
                journal.db.execute('CREATE TABLE f4_window_cycles(binding TEXT PRIMARY KEY,cycle TEXT,deadline INTEGER,max_pages INTEGER)')
                journal.db.execute('CREATE TABLE f4_paused_series(series TEXT PRIMARY KEY,cycle TEXT,observed_ms INTEGER)')
                journal.db.execute('INSERT INTO f4_window_cycles VALUES(?,?,?,?)',(binding,CYCLE,DEADLINE,3))
            journals.append(journal)
        model.now+=1010
        yield model,tuple(journals),windows,wire


def project(journals,windows,wire):
    return g.audit_project(journals,windows,wire=wire,cycle=CYCLE,deadline_ms=DEADLINE,
        max_pages=3,guard=lambda:None,charge=lambda kind,size:None)


class NativeGroupTests(unittest.TestCase):
    def test_actual_all_four_native_journals_wire_debits_join_into_one_lossless_metrics_table(self):
        import pyarrow as pa
        with native_group(g.METRIC_KINDS) as (model,journals,windows,wire):
            before=model.meter._finite(model.now);changes=[journal.db.total_changes for journal in journals]
            output=project(journals,windows,wire)
            table=pa.Table.from_pylist(output['rows'],schema=expected_schema('metrics',24))
            self.assertEqual(table.to_pylist(),output['rows']);self.assertEqual(len(model.calls),8)
            self.assertEqual(model.meter._finite(model.now),before)
            self.assertEqual([journal.db.total_changes for journal in journals],changes)
            self.assertEqual(len(output['source_reports']),4)
            self.assertEqual(output['rows'][0]['sum_open_interest'],Decimal('.1'))
            self.assertEqual(output['rows'][0]['count_long_short_ratio'],Decimal('1.05'))
            self.assertFalse(output['report']['consumer_released'])

    def test_actual_minute_and_daily18_original_source_and_existing_public_schema(self):
        import pyarrow as pa
        for kind,scale in (('minute',24),('daily',18)):
            with self.subTest(kind=kind),native_group((kind,)) as (model,journals,windows,wire):
                output=project(journals,windows,wire)
                table=pa.Table.from_pylist(output['rows'],schema=expected_schema('bars',scale))
                self.assertEqual(table.to_pylist(),output['rows'])
                self.assertEqual(output['report']['group']['amount_scale'],scale)
                self.assertEqual(len(model.calls),2)

    def test_instance_green_auditor_cannot_replace_exact_original_audit_when_joining_features(self):
        from collectors.okx.catalog import QualificationError
        with native_group(g.METRIC_KINDS) as (model,journals,windows,wire):
            last=journals[-1]
            with last.db:last.db.execute('UPDATE current_events SET row_no=row_no+1')
            with patch.object(last,'audit',return_value=dict(status='PRIVATE_PAGE_SOURCE_EXACT_AUDIT_PASS',rows=8)):
                with self.assertRaisesRegex(QualificationError,'ALL_CURRENT_KEYS'):project(journals,windows,wire)
            self.assertEqual(len(model.calls),8)

    def test_actual_group_replays_original_eight_wire_pages_into_fresh_journals_without_new_get(self):
        with native_group(g.METRIC_KINDS) as (model,old,windows,wire),ExitStack() as contexts:
            journals=tuple(contexts.enter_context(VenueJournal(wire.root.parent/('replay-'+kind),guard=lambda:None))
                for kind in g.METRIC_KINDS)
            before=model.meter._finite(model.now)
            result=g.capture_audit_project(journals,windows,wire=wire,cycle=CYCLE,deadline_ms=DEADLINE,
                max_pages=3,guard=lambda:None,charge=lambda *a:None,emit=lambda value:None,
                now_ms=lambda:model.now,sleep=lambda seconds:None)
            self.assertEqual(len(model.calls),8);self.assertEqual(model.meter._finite(model.now),before)
            self.assertEqual(len(result['source_capture']),4)
            self.assertFalse(result['report']['consumer_released'])


if __name__=='__main__':unittest.main()
