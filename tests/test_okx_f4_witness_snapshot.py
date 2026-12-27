"""Generated SQLite only; no real ledger, native dependency or runtime start."""
from collections import OrderedDict
import hashlib
import json
import math
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch
from tools.okx_overnight import f4_witness_snapshot as w,f_finish_budget as f


class WitnessSnapshot(unittest.TestCase):
    def setUp(self):
        self.db=sqlite3.connect(':memory:');self.addCleanup(self.db.close)
        self.tables=('fixture_a','fixture_b');self.cache=OrderedDict();self.stamp=100.
        for table in self.tables:
            self.db.execute('CREATE TABLE '+table+'(body,sha256)')
            raw=json.dumps({'witness':table});pin=hashlib.sha256(raw.encode()).hexdigest()
            self.db.execute('INSERT INTO '+table+' VALUES(?,?)',(raw,pin))
        self.records=Mock(side_effect=self.read_records)
        self.validate=Mock(side_effect=self.read_records)

    def read_records(self,db):
        values=[]
        for table in self.tables:
            rows=db.execute('SELECT body,sha256 FROM '+table).fetchall()
            f.require(len(rows)==1,'ONE')
            raw,pin=rows[0]
            f.require(type(raw) is str and hashlib.sha256(raw.encode()).hexdigest()==pin,'HASH')
            json.loads(raw);values.append((table,pin))
        return tuple(values)

    def call(self,db=None):
        return w.deadline(self.db if db is None else db,cache=self.cache,
            read_records=self.records,validate=self.validate,now=lambda:self.stamp,deadline_epoch=1234)

    def test_same_bytes_use_one_statement_and_no_json_or_hash_reparse(self):
        self.assertEqual(self.call(),1234);statements=[]
        self.db.set_trace_callback(statements.append)
        for _ in range(100):self.assertEqual(self.call(),1234)
        self.assertEqual(len(statements),100)
        self.assertTrue(all(s.count('LIMIT 2')==len(self.tables)
            and ' & ' in s and 'ORDER BY' not in s for s in statements))
        self.assertEqual(self.records.call_count,1);self.assertEqual(self.validate.call_count,1)

    def test_full_authority_still_validates_each_fifteen_seconds(self):
        self.call();self.stamp=114.999;self.call();self.assertEqual(self.validate.call_count,1)
        self.stamp=115;self.call();self.assertEqual(self.validate.call_count,2)

    def test_exact_live_comparison_returns_only_bounded_flags_not_proof_payloads(self):
        self.call();entry=self.cache[self.db]
        self.assertEqual(self.db.execute(entry[4]).fetchall(),[(2,1)])
        with patch.object(w,'snapshot',side_effect=AssertionError('NO_PAYLOAD_COPY')):
            self.assertEqual(self.call(),1234)
        self.assertEqual(self.records.call_count,1)

    def test_missing_and_duplicate_rows_cannot_cancel_in_an_aggregate(self):
        self.call();row=self.db.execute('SELECT * FROM fixture_b').fetchone()
        self.db.execute('DELETE FROM fixture_a')
        self.db.execute('INSERT INTO fixture_b VALUES(?,?)',row)
        with self.assertRaisesRegex(f.Refused,'CHANGED_BYTES'):self.call()

    def test_all_tables_are_read_after_an_earlier_mismatch(self):
        seen=[]
        self.db.create_function('witness_read',2,lambda table,body:seen.append(table) or body)
        self.db.execute('ALTER TABLE fixture_b RENAME TO underlying_b')
        self.db.execute("CREATE VIEW fixture_b AS SELECT witness_read('b',body) AS body,sha256 FROM underlying_b")
        self.call();seen.clear()
        self.db.execute("UPDATE fixture_a SET body='mismatch'")
        with self.assertRaisesRegex(f.Refused,'CHANGED_BYTES'):self.call()
        self.assertIn('b',seen)  # Bitwise AND must not short-circuit this read.

    def test_sixteen_tables_need_no_sort_and_keep_the_exact_existing_fence(self):
        tables=tuple('bounded_'+str(i) for i in range(16))
        for table in tables:
            self.db.execute('CREATE TABLE '+table+'(body,sha256)')
            self.db.execute('INSERT INTO '+table+' VALUES(?,?)',('{"pinned":true}','a'*64))
        statement=w.exact_query(tables,w.snapshot(self.db,tables))
        self.assertTrue(w.exact_matches(self.db,statement,16))
        self.assertFalse(w.exact_matches(self.db,statement,15))
        plans=self.db.execute('EXPLAIN QUERY PLAN '+statement).fetchall()
        self.assertFalse(any('TEMP B-TREE' in row[-1] for row in plans))
        for table in tables:
            self.db.execute('UPDATE '+table+" SET body='changed'")
            self.assertFalse(w.exact_matches(self.db,statement,16))
            self.db.execute('UPDATE '+table+' SET body=?',('{"pinned":true}',))

    def test_binary_comparison_keeps_unicode_null_quotes_and_nocase_exact(self):
        self.db.execute('DROP TABLE fixture_a')
        self.db.execute('CREATE TABLE fixture_a(body TEXT COLLATE NOCASE,sha256 TEXT COLLATE NOCASE)')
        raw=json.dumps({'literal':"á'\x00é",'case':'A'},ensure_ascii=False)
        pin=hashlib.sha256(raw.encode()).hexdigest()
        self.db.execute('INSERT INTO fixture_a VALUES(?,?)',(raw,pin));self.call()
        self.db.execute('UPDATE fixture_a SET body=?',(raw.replace('A','a'),))
        with self.assertRaisesRegex(f.Refused,'CHANGED_BYTES'):self.call()
        self.db.execute('UPDATE fixture_a SET body=?,sha256=?',(raw,pin.upper()))
        with self.assertRaisesRegex(f.Refused,'CHANGED_BYTES'):self.call()
        self.db.execute('UPDATE fixture_a SET sha256=?',(pin,));self.assertEqual(self.call(),1234)

    def test_large_live_replacement_and_duplicate_of_correct_row_never_match(self):
        self.call();old=self.db.execute('SELECT * FROM fixture_a').fetchone()
        self.db.execute('UPDATE fixture_a SET body=?',('x'*65537,))
        with self.assertRaisesRegex(f.Refused,'CHANGED_BYTES'):self.call()
        self.db.execute('UPDATE fixture_a SET body=?,sha256=?',old)
        self.db.execute('INSERT INTO fixture_a VALUES(?,?)',old)
        with self.assertRaisesRegex(f.Refused,'CHANGED_BYTES'):self.call()

    def test_full_refresh_mutation_is_detected_after_prior_cached_success(self):
        self.call();old=self.cache[self.db];self.stamp=115
        self.validate.side_effect=lambda db:db.execute("UPDATE fixture_a SET body='changed'")
        with self.assertRaisesRegex(f.Refused,'DURING_VALIDATION'):self.call()
        self.assertEqual(self.cache[self.db],old)

    def test_compiled_comparison_rereads_external_commits_and_never_repins(self):
        with tempfile.TemporaryDirectory(prefix='hmd-witness-generated-') as folder:
            file=Path(folder)/'fixture.sqlite'
            first=sqlite3.connect(file,isolation_level=None)
            second=sqlite3.connect(file,isolation_level=None)
            try:
                self.db.commit();self.db.backup(first);self.call(first)
                second.execute('BEGIN');second.execute("UPDATE fixture_a SET body='rolled-back'")
                second.rollback();self.assertEqual(self.call(first),1234)
                old=self.cache[first]
                changed=json.dumps({'witness':'new-valid-digest'})
                second.execute('UPDATE fixture_a SET body=?,sha256=?',
                    (changed,hashlib.sha256(changed.encode()).hexdigest()))
                with self.assertRaisesRegex(f.Refused,'CHANGED_BYTES'):self.call(first)
                self.assertEqual(self.cache[first],old)
            finally:
                first.close();second.close()

    def test_exact_comparison_cannot_expand_table_fence_or_accept_unpinned_types(self):
        rows=w.snapshot(self.db,self.tables)
        for tables,values in [(tuple('a'+str(i) for i in range(17)),rows),
                (self.tables,rows[:1]),(self.tables,((0,b'{}','0'*64),rows[1])),
                (self.tables,((False,'{}','0'*64),rows[1])),
                (self.tables,((0,'x'*65537,'0'*64),rows[1]))]:
            with self.subTest(tables=tables),self.assertRaises(f.Refused):w.exact_query(tables,values)

    def test_any_live_body_or_hash_change_refused_even_with_valid_rehash(self):
        for table in self.tables:
            for rehash in (False,True):
                with self.subTest(table=table,rehash=rehash):
                    self.cache.clear();old=self.db.execute('SELECT * FROM '+table).fetchone();self.call()
                    raw=json.dumps({'changed':table});pin=hashlib.sha256(raw.encode()).hexdigest() if rehash else old[1]
                    self.db.execute('UPDATE '+table+' SET body=?,sha256=?',(raw,pin))
                    before=self.cache[self.db]
                    with self.assertRaisesRegex(f.Refused,'CHANGED_BYTES'):self.call()
                    self.assertEqual(self.cache[self.db],before)
                    self.db.execute('UPDATE '+table+' SET body=?,sha256=?',old)

    def test_deleted_duplicate_missing_and_replaced_table_refused(self):
        self.call();self.db.execute('DELETE FROM fixture_a')
        with self.assertRaises(f.Refused):self.call()
        self.db.execute("INSERT INTO fixture_a VALUES('{}',?)",('0'*64,))
        self.db.execute("INSERT INTO fixture_a VALUES('{}',?)",('0'*64,))
        with self.assertRaises(f.Refused):self.call()
        self.db.execute('DROP TABLE fixture_a')
        with self.assertRaises(sqlite3.Error):self.call()

    def test_oversized_blob_null_and_nonstring_rows_refused(self):
        self.call()
        for raw,pin in [('x'*65537,'0'*64),(b'{}','0'*64),(None,'0'*64),('{}',b'0'*64),('{}','x'*65)]:
            with self.subTest(type=type(raw),pin=type(pin)):
                self.db.execute('UPDATE fixture_a SET body=?,sha256=?',(raw,pin))
                with self.assertRaises(f.Refused):self.call()

    def test_invalid_initial_hash_never_cached(self):
        self.db.execute("UPDATE fixture_a SET sha256=?",('0'*64,))
        with self.assertRaises(f.Refused):self.call()
        self.assertFalse(self.cache)

    def test_mutation_during_full_validation_never_cached(self):
        self.validate.side_effect=lambda db:db.execute("UPDATE fixture_a SET body='changed'")
        with self.assertRaisesRegex(f.Refused,'DURING_VALIDATION'):self.call()
        self.assertFalse(self.cache)

    def test_authority_failure_never_becomes_cached_pass(self):
        self.validate.side_effect=ValueError('AUTHORITY_FAILED')
        for _ in range(2):
            with self.assertRaisesRegex(ValueError,'AUTHORITY_FAILED'):self.call()
        self.assertFalse(self.cache)

    def test_finite_clock_strict_rewind_rejection(self):
        self.call()
        for value in (True,math.inf,math.nan,99.):
            with self.subTest(value=value):
                self.stamp=value
                with self.assertRaises(f.Refused):self.call()

    def test_sql_identifiers_duplicates_and_table_count_are_bounded(self):
        for tables in [(),('a;DROP TABLE x',),('fixture_a','fixture_a'),tuple('a'+str(i) for i in range(17))]:
            with self.subTest(tables=tables),self.assertRaises(f.Refused):w.query(tables)

    def test_connections_do_not_share_a_pass_and_cache_has_four_entries(self):
        self.call();connections=[]
        for _ in range(5):
            db=sqlite3.connect(':memory:');connections.append(db);self.addCleanup(db.close)
            # Independent generated rows, no original production IO.
            for table in self.tables:
                db.execute('CREATE TABLE IF NOT EXISTS '+table+'(body,sha256)')
                db.execute('DELETE FROM '+table)
                db.execute('INSERT INTO '+table+' SELECT ?,?',self.db.execute('SELECT * FROM '+table).fetchone())
            self.call(db)
        self.assertEqual(len(self.cache),4);self.assertNotIn(self.db,self.cache)
        self.assertEqual(self.validate.call_count,6)

    def test_mutable_meta_stop_clock_and_policy_still_checked_each_call(self):
        from unittest.mock import patch
        binding='a'*64;stamp=f.ACTIVATED*1000
        self.db.execute('CREATE TABLE meta(id,binding,policy,last_ms,last_get_ms,temp_peak,stop_reason)')
        self.db.execute('INSERT INTO meta VALUES(1,?,?,?,NULL,0,NULL)',(binding,f.policy_sha(),stamp))
        def live_deadline(db):
            self.call(db)
            return f.ACTIVATED+100
        with patch.object(f,'effective_deadline',side_effect=live_deadline):
            f._meta(self.db,binding,stamp)
            self.db.execute("UPDATE meta SET stop_reason='KEEP_FAILED'")
            with self.assertRaisesRegex(f.Refused,'STOPPED_RETAINED'):f._meta(self.db,binding,stamp)
            self.db.execute('UPDATE meta SET stop_reason=NULL,last_ms=?',(stamp+1,))
            with self.assertRaisesRegex(f.Refused,'NO_BACKDATED_CLOCK'):f._meta(self.db,binding,stamp)
            self.db.execute("UPDATE meta SET last_ms=?,policy='changed'",(stamp,))
            with self.assertRaisesRegex(f.Refused,'IMMUTABLE_BINDING_AND_POLICY'):f._meta(self.db,binding,stamp)

    def test_selected_authority_presence_is_read_once_per_call_not_cached(self):
        from types import SimpleNamespace
        from tools.okx_overnight import f4r_context as context
        candidate=SimpleNamespace(exists=Mock(return_value=True),
            authenticated_deadline=Mock(return_value=1234))
        with patch.dict('os.environ',{context.KEY:context.DISK_NAME}), \
                patch.object(context,'authority_module',return_value=candidate):
            self.assertEqual(f.effective_deadline(self.db),1234)
            self.assertEqual(f.effective_deadline(self.db),1234)
            self.assertEqual(candidate.exists.call_count,2)
            self.assertEqual(candidate.authenticated_deadline.call_count,2)
            candidate.authenticated_deadline.side_effect=sqlite3.OperationalError('table removed after presence check')
            with self.assertRaisesRegex(sqlite3.OperationalError,'table removed'):
                f.effective_deadline(self.db)
            self.assertEqual(candidate.exists.call_count,3)


if __name__=='__main__':unittest.main()
