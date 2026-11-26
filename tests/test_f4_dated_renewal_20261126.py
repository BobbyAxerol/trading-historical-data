"""Generated HOST adapter fixtures only; no real state, process or network."""
import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock,patch
from tools import f4_dated_renewal_20261126 as h


class DatedRenewalTests(unittest.TestCase):
    def row(self):
        return ('F4','PREP','PENDING','a'*64,json.dumps(h.old.PREP),0,0)

    def test_candidate_keeps_financial_and_executable_identities_separate(self):
        from tools.okx_overnight import f4gap_runtime as gap
        original={'old_source_empty_streams':[],'generated':True}
        with patch.object(gap,'authenticate_probe',return_value=original) as probe:
            value=h.candidate('b'*64)
        self.assertEqual(value['financial_prep_token'],h.old.TOKEN)
        self.assertEqual(value['financial_worker_token'],h.old.WORKER)
        self.assertEqual(value['financial_source_zip_sha256'],h.old.ZIP)
        self.assertEqual(value['executable_source_zip_sha256'],'b'*64)
        self.assertNotEqual(value['financial_source_zip_sha256'],value['executable_source_zip_sha256'])
        self.assertEqual(value['financial_manifest_sha256'],h.a.read_pin.OLD)
        self.assertEqual(value['read_manifest_sha256'],h.a.MANIFEST)
        self.assertEqual(value['original60_proof_sha256'],hashlib.sha256(h.old.encoded(original)).hexdigest())
        self.assertEqual((value['max_gets'],len(value['requests'])),(20,20))
        self.assertEqual(value['max_response_bytes'],h.old.PREP['response_bytes'])
        self.assertEqual((value['first_epoch'],value['prep_end_epoch'],value['deadline_epoch']),
                         (h.a.FIRST,h.a.PREP_END,h.a.DEADLINE))
        probe.assert_called_once()

    def test_invalid_digest_refuses_before_original_probe(self):
        from tools.okx_overnight import f4gap_runtime as gap
        with patch.object(gap,'authenticate_probe') as probe:
            with self.assertRaises(Exception):h.candidate('not-a-sha256')
        probe.assert_not_called()

    def pending_fixture(self,root):
        db=Mock();db.execute.return_value.fetchone.return_value=self.row()
        return db,[patch.object(h.a,'selected',return_value=True),
            patch.object(h.c,'context',return_value={'root':Path(root)}),
            patch.object(h.a,'authority',return_value=({'generated':True},'c'*64)),
            patch.object(h.old,'authority',return_value=({'source_sha256':'a'*64},'d'*64)),
            patch.object(h.f,'_meta'),patch.object(h.a,'financial_source',return_value=h.old.ZIP)]

    def test_pending_checks_original_hold_and_qualified_join_without_writes(self):
        from contextlib import ExitStack
        with TemporaryDirectory() as folder:
            db,patches=self.pending_fixture(folder)
            with ExitStack() as stack:
                for p in patches:stack.enter_context(p)
                value=h.pending(db,'b'*64)
            self.assertEqual(value['authority_sha256'],'c'*64)
            self.assertEqual(value['financial_host_authority_sha256'],'d'*64)
            self.assertEqual(db.execute.call_count,1)
            statement,args=db.execute.call_args.args
            self.assertTrue(statement.startswith('SELECT '))
            self.assertEqual(args,(h.old.TOKEN,))

    def test_original_hold_mutations_and_wrong_join_refuse(self):
        from contextlib import ExitStack
        with TemporaryDirectory() as folder:
            db,patches=self.pending_fixture(folder)
            with ExitStack() as stack:
                for p in patches:stack.enter_context(p)
                for index,value in ((0,'OTHER'),(1,'WORKER'),(2,'PASS'),(3,'e'*64),
                                    (4,json.dumps(dict(h.old.PREP,cpu_millis=1))),
                                    (5,21),(6,h.old.PREP['response_bytes']+1)):
                    row=list(self.row());row[index]=value
                    db.execute.return_value.fetchone.return_value=tuple(row)
                    with self.subTest(index=index),self.assertRaises(Exception):h.pending(db,'b'*64)
                db.execute.return_value.fetchone.return_value=self.row()
                with patch.object(h.a,'financial_source',return_value='f'*64),self.assertRaises(Exception):
                    h.pending(db,'b'*64)

    def test_stop_retained_refuses_before_any_authority_or_ledger_access(self):
        with TemporaryDirectory() as folder,patch.object(h.a,'selected',return_value=True),\
                patch.object(h.c,'context',return_value={'root':Path(folder)}),\
                patch.object(h.a,'authority') as authority:
            (Path(folder)/'STOP.json').touch()
            db=Mock()
            with self.assertRaises(Exception):h.pending(db,'b'*64)
            authority.assert_not_called();db.execute.assert_not_called()

    def test_expired_clock_stops_before_config_or_network(self):
        with patch.object(h,'pending'),patch.object(h.a,'selected',return_value=True),\
                patch.object(h,'now',return_value=h.a.PREP_END*1000),\
                patch.object(h,'candidate') as candidate:
            with self.assertRaises(Exception):h.execute(Mock(),Mock(),'b'*64)
            candidate.assert_not_called()

    def test_consumed_renewal_refuses_before_shared_or_filesystem(self):
        cfg={'generated':'exact'};raw=json.dumps(cfg).encode();db=Mock();shared=Mock()
        db.execute.return_value.fetchone.return_value=(1,0)
        with patch.object(h,'pending'),patch.object(h.a,'selected',return_value=True),\
                patch.object(h,'now',return_value=(h.a.PREP_END-1000)*1000),\
                patch.object(h,'candidate',return_value=cfg),patch.object(h,'read',return_value=raw),\
                patch.object(h.old,'call',return_value=raw):
            with self.assertRaises(Exception):h.execute(db,shared,'b'*64)
        shared.report.assert_not_called();shared.reserve.assert_not_called()

    def test_dirty_config_refuses_before_get_counter_or_shared(self):
        cfg={'generated':'exact'};db=Mock();shared=Mock()
        with patch.object(h,'pending'),patch.object(h.a,'selected',return_value=True),\
                patch.object(h,'now',return_value=(h.a.PREP_END-1000)*1000),\
                patch.object(h,'candidate',return_value=cfg),\
                patch.object(h,'read',return_value=json.dumps(cfg).encode()),\
                patch.object(h.old,'call',return_value=b'different git bytes'):
            with self.assertRaises(Exception):h.execute(db,shared,'b'*64)
        db.execute.assert_not_called();shared.report.assert_not_called();shared.reserve.assert_not_called()


if __name__=='__main__':unittest.main()
