"""Generated-state equivalence oracle; never opens a retained/live ledger."""
import hashlib
import json
import sqlite3
import unittest
from unittest.mock import patch
from tests import test_okx_f4r_recovery as recovery
from tools.okx_overnight import f4r_stop as stop, f4guard_cost_authority as authority


def fixture():
    case=recovery.Recovery();case.setUp();case.close();case.acknowledge()
    return case


def outcome(function,db,meta):
    try:return ('return',function(db,meta))
    except Exception as error:return ('error',type(error).__module__,type(error).__name__,str(error))


class GuardCostTests(unittest.TestCase):
    def setUp(self):
        self.case=fixture();self.addCleanup(self.case.doCleanups)
        self.db=self.case.shared.db
        self.addCleanup(stop._static_proof.cache_clear)
        self.addCleanup(stop._row_proof.cache_clear)

    def same(self,db=None,expected=None):
        db=self.db if db is None else db
        meta=db.execute('SELECT * FROM meta WHERE id=1').fetchone()
        original=outcome(stop.acknowledged_original,db,meta)
        candidate=outcome(stop.acknowledged,db,meta)
        self.assertEqual(original,candidate)
        if expected is not None:self.assertEqual(candidate,expected)
        return candidate

    def test_unchanged_bytes_reuse_derivation_not_live_queries(self):
        self.same(expected=('return',True));before=stop._static_proof.cache_info()
        statements=[];self.db.set_trace_callback(statements.append)
        self.same();self.db.set_trace_callback(None)
        self.assertGreater(stop._static_proof.cache_info().hits,before.hits)
        self.assertTrue(any('OVERRUN_STOP' in value for value in statements))
        self.assertTrue(any('SELECT body,sha256' in value for value in statements))
        self.assertTrue(any('SELECT * FROM reservations' in value for value in statements))

    def test_same_connection_old_row_mutation_refused(self):
        self.same();self.db.execute("UPDATE reservations SET item=?",('a'*64,))
        self.assertEqual(self.same()[0],'error')

    def test_rollback_rechecks_content(self):
        self.same();self.db.execute('BEGIN')
        self.db.execute("UPDATE reservations SET item=?",('a'*64,))
        self.assertEqual(self.same()[0],'error');self.db.execute('ROLLBACK')
        self.same(expected=('return',True))

    def test_external_commit_rechecks_content(self):
        self.same()
        with sqlite3.connect(self.case.shared_path) as other:
            other.execute("UPDATE reservations SET item=?",('a'*64,))
        self.assertEqual(self.same()[0],'error')

    def test_external_rollback_preserves_original(self):
        self.same()
        with sqlite3.connect(self.case.shared_path) as other:
            other.execute('BEGIN');other.execute("UPDATE reservations SET item=?",('a'*64,))
            other.rollback()
        self.same(expected=('return',True))

    def test_reopen_connection_has_separate_proof(self):
        self.same()
        with sqlite3.connect(self.case.shared_path) as other:
            other.row_factory=sqlite3.Row;self.same(other,('return',True))
        self.assertGreaterEqual(stop._static_proof.cache_info().currsize,2)

    def test_schema_change_invalidates_derivation(self):
        self.same();before=stop._static_proof.cache_info().misses
        self.db.execute('CREATE TABLE unrelated_fixture(id INTEGER)');self.same()
        self.assertGreater(stop._static_proof.cache_info().misses,before)

    def test_cleared_stop_not_hidden_by_cached_proof(self):
        self.same();self.db.execute("UPDATE meta SET stop_reason=''")
        self.assertIn('CLEARED_HISTORICAL_STOP',self.same()[-1])

    def test_different_stop_is_not_acknowledged(self):
        self.same();self.db.execute("UPDATE meta SET stop_reason='different'")
        self.same(expected=('return',False))

    def test_live_binding_change_not_cached(self):
        self.same();self.db.execute("UPDATE meta SET binding=?",('e'*64,))
        self.assertEqual(self.same()[0],'error')

    def test_changed_overrun_state_is_not_cached(self):
        self.same();self.db.execute("UPDATE reservations SET state='SETTLED'")
        self.assertEqual(self.same()[0],'error')

    def test_policy_input_change_not_cached(self):
        self.same()
        with patch.object(stop.approved,'PROPOSAL','f'*64):
            self.assertEqual(self.same()[0],'error')
        self.same(expected=('return',True))

    def test_authority_body_change_not_cached(self):
        self.same()
        triggers=self.db.execute("SELECT name FROM sqlite_master WHERE type='trigger' AND tbl_name=?",(stop.TABLE,)).fetchall()
        for row in triggers:self.db.execute('DROP TRIGGER '+row[0])
        raw=self.db.execute('SELECT body FROM '+stop.TABLE).fetchone()[0]
        value=json.loads(raw);value['authority']['owner_approval']='not approved'
        changed=json.dumps(value)
        self.db.execute('UPDATE '+stop.TABLE+' SET body=?,sha256=?',(changed,hashlib.sha256(changed.encode()).hexdigest()))
        self.assertEqual(self.same()[0],'error')

    def test_interrupt_keeps_sqlite_original_exception(self):
        self.same();meta=self.db.execute('SELECT * FROM meta WHERE id=1').fetchone()
        self.db.set_progress_handler(lambda:1,1)
        try:
            old=outcome(stop.acknowledged_original,self.db,meta)
            new=outcome(stop.acknowledged,self.db,meta)
            self.assertEqual(old,new);self.assertEqual(new[1:3],('sqlite3','OperationalError'))
        finally:self.db.set_progress_handler(None,0)

    def test_bounded_immutable_cache_and_exact_new_authority(self):
        self.assertEqual(stop._static_proof.cache_info().maxsize,16)
        self.assertEqual(stop._row_proof.cache_info().maxsize,16)
        value=authority.expected()
        self.assertEqual(value['max_native_starts'],2)
        self.assertEqual(value['max_probe_starts'],2)
        self.assertEqual(value['max_matching_starts'],2)
        self.assertTrue(value['unused_corrective_pair_renounced'])
        self.assertFalse(value['old_costs_reset'])
        self.assertEqual(authority.DEADLINE,1795333517)
        self.assertEqual(authority.PREP['cpu_millis'],4000000)
        self.assertEqual(authority.PREP['requests'],0)
        self.assertIsNone(authority.WORKER_TOKEN)

    def test_approved_pin_bridge_only_two_leaves(self):
        old=dict(updated_at='2026-11-21T01:12:11+00:00',datasets=[{} for _ in range(6)])
        old['datasets'][5]=dict(dataset_id='binance_daily_matrix',
            audit_sha256='aaa8964b226ed595643c6479d3153ccc3ba46fc020c15eb8b618049fdf542357')
        new=json.loads(json.dumps(old));new['updated_at']='2026-11-22T01:12:09+00:00'
        new['datasets'][5]['audit_sha256']='2faa1a67efa53ae03addab9600630e4f7d3d566e6edfba2857e835494c64584b'
        raw=json.dumps(old).encode();changed=json.dumps(new).encode()
        with patch.object(authority.parent,'MANIFEST',hashlib.sha256(raw).hexdigest()),patch.object(authority,'MANIFEST',hashlib.sha256(changed).hexdigest()):
            authority.bridge(raw,changed)
        new['datasets'][0]['outside_scope']=True;changed=json.dumps(new).encode()
        with patch.object(authority.parent,'MANIFEST',hashlib.sha256(raw).hexdigest()),patch.object(authority,'MANIFEST',hashlib.sha256(changed).hexdigest()):
            with self.assertRaisesRegex(stop.finite.Refused,'ONLY_APPROVED_TWO_LEAF'):authority.bridge(raw,changed)

    def test_policy_hash_is_exact_and_all_mutable_inputs_invalidate(self):
        budget=stop.finite
        self.assertEqual(budget.policy_sha(),budget.policy_sha_original())
        for name,value in (('ACTIVATED',budget.ACTIVATED+1),('DEADLINE',budget.DEADLINE+1),
                ('CAPS',dict(budget.CAPS,cpu_millis=123)),
                ('STAGES',dict(budget.STAGES,F4=(1,2,3))),('TEMP_CAP',7),
                ('CORRECTIONS',budget.CORRECTIONS|{'GENERATED'}),
                ('HARD_FAILURES',budget.HARD_FAILURES|{'GENERATED'})):
            with self.subTest(name=name),patch.object(budget,name,value):
                self.assertEqual(budget.policy_sha(),budget.policy_sha_original())
        self.assertEqual(budget.policy_sha(),budget.policy_sha_original())


if __name__=='__main__':unittest.main()
