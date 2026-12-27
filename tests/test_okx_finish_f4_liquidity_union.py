"""Generated SQLite ONLY: no native imports, real payloads or runtime proof.

Parquet names/hashes are metadata fixtures; no Parquet file exists or is opened.
Passing these tests is not original source/readback, qualification or release.
"""
from copy import deepcopy
from dataclasses import replace
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx.liquidity_pilot.liquidity import Store, base_row, rfq_rows, candle_rows
from tools.okx_overnight import f_finish_f4_liquidity_union as u


class LiquidityUnionTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(); self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.charges = []
        self.limits = u.Limits(index_bytes=u.MIB, events=1000, parts=100, series=100, batch_rows=2)
        self.old = self.locator('old', row_id=9)
        self.incoming = self.locator('incoming', row_id=10, event=180000)

    def test_actual_locator_callback_rethrows_original_and_keeps_input_pin(self):
        stop=RuntimeError('GENERATED_LOCATOR_AUTHORIZATION_STOP');active=[False]
        def guard():
            if active[0]:raise stop
        with self.assertRaises(RuntimeError) as caught:
            with u._locator(self.old,limits=self.limits,guard=guard,charge=self.charge) as (db,_,_):
                active[0]=True
                db.execute('WITH RECURSIVE x(n) AS (VALUES(0) UNION ALL SELECT n+1 FROM x WHERE n<10000) SELECT sum(n) FROM x').fetchone()
        self.assertIs(caught.exception,stop)
        self.assertIsInstance(stop.__cause__,sqlite3.OperationalError)
        self.assertEqual(hashlib.sha256(self.old.path.read_bytes()).hexdigest(),self.old.sha256)

    def test_actual_union_disables_interrupted_handler_before_rollback(self):
        target=self.root/'interrupted-union.sqlite';connect=sqlite3.connect
        stop=RuntimeError('GENERATED_UNION_AUTHORIZATION_STOP');inside=[False];rollbacks=[];outputs=[]
        class InterruptedOutput(sqlite3.Connection):
            def set_progress_handler(self,handler,steps):
                self.disabled=handler is None
                if handler is None:return super().set_progress_handler(None,0)
                def callback():
                    inside[0]=True
                    try:return handler()
                    finally:inside[0]=False
                return super().set_progress_handler(callback,1)
            def rollback(self):
                assert self.disabled
                rollbacks.append(1);return super().rollback()
        def connected(path,*args,**kwargs):
            if str(path)==str(target):
                kwargs['factory']=InterruptedOutput
                result=connect(path,*args,**kwargs);outputs.append(result);return result
            return connect(path,*args,**kwargs)
        def guard():
            if inside[0] and outputs and outputs[0].in_transaction:raise stop
        with patch.object(u.sqlite3,'connect',side_effect=connected),self.assertRaises(RuntimeError) as caught:
            self.union(destination=target,guard=guard)
        self.assertIs(caught.exception,stop);self.assertEqual(rollbacks,[1])
        self.assertTrue(target.exists())
        self.assertEqual(hashlib.sha256(self.old.path.read_bytes()).hexdigest(),self.old.sha256)

    def guard(self):
        pass

    def charge(self, name, amount):
        self.charges.append((name, amount))

    def pin(self, path, *, descriptor='a'*64, records_max=None):
        index_sha = hashlib.sha256(path.read_bytes()).hexdigest(); size = path.stat().st_size
        with sqlite3.connect(path) as db:
            indexed = db.execute('SELECT max(row_id) FROM events').fetchone()[0] or 1
            parts = db.execute('SELECT max(id) FROM parts').fetchone()[0] or 1
        body = u.encoded(dict(status='ACCEPTED_PUBLIC_SNAPSHOT', contract=u.CONTRACT,
            snapshot_id=descriptor, index=dict(path='crypto/okx/liquidity/generated/'+path.name,
            sha256=index_sha, bytes=size), watermarks=[records_max if records_max is not None else indexed, parts]))
        return u.LocatorPin(path, index_sha, size, hashlib.sha256(body).hexdigest(), body)

    def descriptor(self, pin, **updates):
        doc = json.loads(pin.descriptor_bytes); doc.update(updates); body = u.encoded(doc)
        return replace(pin, descriptor_bytes=body, descriptor_sha256=hashlib.sha256(body).hexdigest())

    def locator(self, name, *, row_id=9, event=120000, dataset='nitro_candle', bar='1m',
                instrument='ETH-USDT_ETH-USDT-SWAP', part_id=3, series_id=5,
                parts=None, series=None, events=None, records_max=None):
        path = self.root/(name+'.sqlite')
        with sqlite3.connect(path) as db:
            db.executescript(u.SCHEMA)
            db.executemany('INSERT INTO parts VALUES(?,?,?,?,?)', parts or
                [(part_id, 'crypto/okx/liquidity/snapshot='+name+'/part.parquet', 'b'*64, 100, 1)])
            db.executemany('INSERT INTO series VALUES(?,?,?,?,?,?,?)', series or
                [(series_id, dataset, instrument, bar, 1, event, event)])
            db.executemany('INSERT INTO events VALUES(?,?,?,?,?,?)', events or
                [(row_id, series_id, event, part_id, 64, b'x'*32)])
        return self.pin(path, descriptor=hashlib.sha256(name.encode()).hexdigest(), records_max=records_max)

    def base(self, old=None):
        return u.authenticated_id_base(old or self.old, guard=self.guard, charge=self.charge, limits=self.limits)

    def union(self, *, original=None, incoming=None, destination=None, base=None, limits=None, guard=None):
        return u.union_locators(original or self.old, incoming or self.incoming,
            destination or self.root/'union.sqlite', base=base or self.base(), external_audit_sha256='e'*64,
            guard=guard or self.guard, charge=self.charge, limits=limits or self.limits)

    def store(self, name='store'):
        store = Store(self.root/name, {'test': 'generated-f4-private-store'})
        self.addCleanup(store.db.close)
        return store

    def prepare(self, store, old=None):
        return u.prepare_allocator(store, old or self.old, guard=self.guard, charge=self.charge, limits=self.limits)

    def row(self, key='key', event=180000, **extra):
        row = base_row('nitro_trade', 'ETH-USDT_ETH-USDT-SWAP', event, 200000, key, 'd'*64, 0)
        row.update(price='-0.000000000000000001', quantity='1.000000000000000001', raw_json='{}', **extra)
        return row

    def append(self, store, base, rows, **kwargs):
        return u.append_records(store, base, rows, guard=self.guard, **kwargs)

    def rfq(self):
        source = dict(cTime='120000', blockTdId='456', legs=[
            dict(instId='ETH-USDT', side='buy', px='0.000000000000000001', sz='2'),
            dict(instId='BTC-USD-261225-50000-C', side='sell', px='3', sz='1')])
        return rfq_rows([source], 200000, 'd'*64)

    def mutate(self, pin, statement, args=()):
        with sqlite3.connect(pin.path) as db:
            db.execute(statement, args)
        return self.pin(pin.path, descriptor=pin.descriptor_sha256)

    def test_original_maximum_is_read_from_hashed_index_not_row_count(self):
        base = self.base()
        self.assertEqual(base.original_max_row_id, 9)
        self.assertEqual(base.original_indexed_max_row_id, 9)
        self.assertEqual(base.original_index_sha256, self.old.sha256)
        self.assertEqual(base.original_descriptor_sha256, self.old.descriptor_sha256)
        self.assertEqual(self.charges, [('read_bytes', len(self.old.descriptor_bytes)), ('read_bytes', self.old.bytes)])

    def test_authenticated_full_records_watermark_reserves_pending_and_excluded_ids(self):
        old = self.locator('original-with-pending', row_id=9, records_max=27)
        store = self.store(); base = self.prepare(store, old)
        self.assertEqual(base.original_indexed_max_row_id, 9)
        self.assertEqual(base.original_max_row_id, 27)
        self.append(store, base, [self.row()])
        self.assertEqual(store.db.execute('SELECT id FROM records').fetchone(), (28,))
        incoming = self.locator('above-full-watermark', row_id=28)
        report = self.union(original=old, incoming=incoming, base=base)
        self.assertEqual(report['rows'], 2)
        with sqlite3.connect(self.root/'union.sqlite') as db:
            self.assertEqual(list(db.execute('SELECT row_id FROM events ORDER BY row_id')), [(9,), (28,)])
        between = self.locator('collides-pending-floor', row_id=10)
        with self.assertRaisesRegex(ValueError, 'ALLOCATE_DISJOINT_IDS_BEFORE_NEW_PARQUET'):
            self.union(original=old, incoming=between, base=base, destination=self.root/'rejected-floor.sqlite')

    def test_descriptor_bytes_hash_index_binding_and_both_watermarks_are_authenticated(self):
        bad_body = replace(self.old, descriptor_bytes=self.old.descriptor_bytes+b' ')
        with self.assertRaisesRegex(ValueError, 'DESCRIPTOR_SHA256'):
            self.base(bad_body)
        original_index = json.loads(self.old.descriptor_bytes)['index']
        for changed, reason in (
                (self.descriptor(self.old, index=dict(original_index, sha256='f'*64)), 'INDEX_BINDING'),
                (self.descriptor(self.old, index=dict(original_index, bytes=self.old.bytes+1)), 'INDEX_BINDING'),
                (self.descriptor(self.old, watermarks=[8, 3]), 'WATERMARK_BELOW_ACTUAL'),
                (self.descriptor(self.old, watermarks=[9, 2]), 'WATERMARK_BELOW_ACTUAL'),
                (self.descriptor(self.old, watermarks=[True, 3]), 'CAPTURE_AND_MATERIALIZATION'),
                (self.descriptor(self.old, watermarks=[9]), 'CAPTURE_AND_MATERIALIZATION'),
                (self.descriptor(self.old, contract='different'), 'INDEX_BINDING'),
                (self.descriptor(self.old, status='candidate'), 'INDEX_BINDING')):
            with self.subTest(reason=reason), self.assertRaisesRegex(ValueError, reason):
                self.base(changed)

    def test_union_preserves_old_ids_paths_and_all_new_events_without_payload_io(self):
        old_bytes = self.old.path.read_bytes(); incoming_bytes = self.incoming.path.read_bytes()
        # Any attempt to reuse a native/payload reader is a test failure.
        with patch('loaders.okx_liquidity.expected_schema', side_effect=AssertionError('no native schema IO')):
            report = self.union()
        self.assertEqual(self.old.path.read_bytes(), old_bytes)
        self.assertEqual(self.incoming.path.read_bytes(), incoming_bytes)
        with sqlite3.connect(self.root/'union.sqlite') as db:
            self.assertEqual(list(db.execute('SELECT row_id,series_id,part_id FROM events ORDER BY row_id')),
                             [(9, 5, 3), (10, 5, 6)])
            self.assertEqual(db.execute('SELECT path FROM parts WHERE id=3').fetchone()[0],
                             'crypto/okx/liquidity/snapshot=old/part.parquet')
            self.assertEqual(db.execute('SELECT * FROM series').fetchone(),
                             (5, 'nitro_candle', 'ETH-USDT_ETH-USDT-SWAP', '1m', 2, 120000, 180000))
            self.assertEqual({row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")},
                             {'parts', 'series', 'events'})
        self.assertEqual(report['old_events_preserved'], 1)
        self.assertEqual(report['incoming_events_retained'], 1)
        self.assertFalse(report['external_audit_verified'])
        self.assertFalse(report['consumer_released']); self.assertFalse(report['data_accepted'])
        self.assertFalse(report['source_history_complete']); self.assertFalse(report['original_parquet_rewritten'])
        self.assertEqual(report['new_parquet_payload_bytes'], 0)
        self.assertIn(('output_bytes', self.limits.index_bytes), self.charges)

    def test_same_time_same_revision_is_retained_not_silently_deduplicated(self):
        incoming = self.locator('overlap', row_id=12, event=120000)
        report = self.union(incoming=incoming)
        with sqlite3.connect(self.root/'union.sqlite') as db:
            self.assertEqual(list(db.execute('SELECT row_id,event_ms,revision FROM events ORDER BY row_id')),
                             [(9, 120000, b'x'*32), (12, 120000, b'x'*32)])
        self.assertEqual(report['rows'], 2)
        self.assertTrue(report['logical_overlap_and_revisions_not_deduplicated'])

    def test_bulk_copy_keeps_batches_bounded_and_builds_both_indexes_before_full_audit(self):
        events=[(i,5,i*60000,3,64,b'x'*32) for i in range(1,6)]
        old=self.locator('five-old',events=events,
            parts=[(3,'crypto/okx/liquidity/snapshot=five/part.parquet','b'*64,100,5)],
            series=[(5,'nitro_candle','ETH-USDT_ETH-USDT-SWAP','1m',5,60000,300000)])
        target=self.root/'bulk.sqlite';statements=[];batches=[];connect=sqlite3.connect
        class Traced(sqlite3.Connection):
            def executemany(self,sql,rows):
                batch=list(rows);batches.append(len(batch))
                return super().executemany(sql,batch)
        def connected(path,*args,**kwargs):
            if str(path)==str(target):
                kwargs['factory']=Traced
                db=connect(path,*args,**kwargs);db.set_trace_callback(statements.append);return db
            return connect(path,*args,**kwargs)
        with patch.object(u.sqlite3,'connect',side_effect=connected):
            result=self.union(original=old,destination=target,base=self.base(old))
        self.assertEqual(batches,[2,2,1,1]);self.assertEqual(result['old_events_preserved'],5)
        inserts=[i for i,sql in enumerate(statements) if sql.startswith('INSERT INTO events VALUES')]
        for name in ('event_range','event_part'):
            drop=statements.index('DROP INDEX '+name)
            built=next(i for i,sql in enumerate(statements) if sql.startswith('CREATE INDEX '+name+' ON events'))
            self.assertLess(drop,min(inserts));self.assertLess(max(inserts),built)
        with connect(target) as db:
            u._metadata(db,limits=self.limits,guard=self.guard)
            self.assertEqual(db.execute('PRAGMA integrity_check').fetchone(),('ok',))
            self.assertEqual(list(db.execute('SELECT row_id FROM events ORDER BY row_id')),
                [(1,),(2,),(3,),(4,),(5,),(10,)])

    def test_financial_revision_digest_is_preserved_exactly(self):
        incoming = self.mutate(self.incoming, 'UPDATE events SET revision=?', (b'z'*32,))
        self.union(incoming=incoming)
        with sqlite3.connect(self.root/'union.sqlite') as db:
            self.assertEqual(db.execute('SELECT revision FROM events WHERE row_id=10').fetchone(), (b'z'*32,))

    def test_default_256_batch_preserves_every_field_and_reduces_batch_guard_work(self):
        events=[(i*3,5,i*60000,3,64,bytes([i%256])*32) for i in range(1,514)]
        old=self.locator('bounded-batch-old',events=events,
            parts=[(3,'crypto/okx/liquidity/snapshot=batch/part.parquet','b'*64,100,513)],
            series=[(5,'nitro_candle','ETH-USDT_ETH-USDT-SWAP','1m',513,60000,513*60000)])
        incoming=self.locator('bounded-batch-new',row_id=2000,event=514*60000)
        counts=[];outputs=[]
        for size in (128,u.Limits().batch_rows):
            u._METADATA_PROOFS.clear()
            calls=[0]
            def guard():calls[0]+=1
            target=self.root/('batch-'+str(size)+'.sqlite')
            result=self.union(original=old,incoming=incoming,destination=target,base=self.base(old),
                limits=replace(self.limits,batch_rows=size),guard=guard)
            self.assertEqual((result['old_events_preserved'],result['incoming_events_retained']),(513,1))
            with sqlite3.connect(target) as db:
                outputs.append(tuple(tuple(db.execute('SELECT * FROM '+table+' ORDER BY 1'))
                    for table in u.PUBLIC_COLUMNS))
                self.assertEqual(db.execute('PRAGMA integrity_check').fetchone(),('ok',))
            counts.append(calls[0])
        self.assertEqual(u.Limits().batch_rows,256)
        self.assertEqual(outputs[0],outputs[1]);self.assertLess(counts[1],counts[0])
        self.assertEqual(hashlib.sha256(old.path.read_bytes()).hexdigest(),old.sha256)
        self.assertEqual(hashlib.sha256(incoming.path.read_bytes()).hexdigest(),incoming.sha256)
        with self.assertRaisesRegex(ValueError,'FINITE_METADATA_BOUNDS'):
            replace(self.limits,batch_rows=257).validate()

    def test_reuse_requires_a_new_full_hash_live_guard_and_identical_proof_context(self):
        u._METADATA_PROOFS.clear();self.addCleanup(u._METADATA_PROOFS.clear)
        calls=[0]
        def guard():calls[0]+=1
        def read():
            with u._locator(self.old,limits=self.limits,guard=guard,charge=self.charge) as (_,metadata,_):
                return metadata
        with patch.object(u,'_metadata',wraps=u._metadata) as validate:
            first=read();first['events']=999;before=calls[0];charges=len(self.charges)
            self.assertEqual(read()['events'],1)
            self.assertEqual(validate.call_count,1);self.assertGreater(calls[0],before)
            self.assertEqual(self.charges[charges:],[('read_bytes',len(self.old.descriptor_bytes)),
                ('read_bytes',self.old.bytes)])
            with patch.object(u,'DATASETS',u.DATASETS-{'nitro_candle'}), \
                    self.assertRaisesRegex(ValueError,'EXPLICIT_NATIVE_SERIES'):
                read()
            self.assertEqual(validate.call_count,2)

    def test_cached_metadata_cannot_hide_mutation_rehash_invalid_limits_or_sidecars(self):
        u._METADATA_PROOFS.clear();self.addCleanup(u._METADATA_PROOFS.clear)
        self.base();self.assertEqual(len(u._METADATA_PROOFS),1)
        sidecar=Path(str(self.old.path)+'-wal');sidecar.symlink_to(self.root/'missing')
        with self.assertRaisesRegex(ValueError,'REFUSES_ALL_SIDECARS'):self.base()
        sidecar.unlink()  # Only the generated dangling symlink in this fixture.
        with sqlite3.connect(self.old.path) as db:db.execute('UPDATE events SET revision=?',(b'z',))
        with self.assertRaisesRegex(ValueError,'PINNED_INDEX_SHA256'):self.base()
        changed=self.pin(self.old.path)
        with self.assertRaisesRegex(ValueError,'ALL_EVENT_TYPES'):self.base(changed)
        self.assertEqual(len(u._METADATA_PROOFS),1)  # Invalid rehash cannot mint a proof.
        with self.assertRaisesRegex(ValueError,'EXACT_INPUT_PINS'):
            u.authenticated_id_base(self.old,guard=self.guard,charge=self.charge,
                limits=replace(self.limits,index_bytes=4096))

    def test_metadata_proof_cache_is_bounded_and_failed_live_guard_never_installs(self):
        u._METADATA_PROOFS.clear();self.addCleanup(u._METADATA_PROOFS.clear)
        def stop():raise RuntimeError('GENERATED_LIVE_STOP')
        with self.assertRaisesRegex(RuntimeError,'GENERATED_LIVE_STOP'):
            u.authenticated_id_base(self.old,guard=stop,charge=self.charge,limits=self.limits)
        self.assertFalse(u._METADATA_PROOFS)
        for i in range(5):self.base(self.locator('proof-'+str(i),row_id=10+i))
        self.assertEqual(len(u._METADATA_PROOFS),4)

    def test_metadata_proof_is_not_installed_when_post_validation_guard_fails(self):
        u._METADATA_PROOFS.clear();self.addCleanup(u._METADATA_PROOFS.clear)
        validated=[False];original=u._metadata
        def validate(*args,**kwargs):
            result=original(*args,**kwargs);validated[0]=True;return result
        def guard():
            if validated[0]:raise RuntimeError('GENERATED_AFTER_FULL_VALIDATION_STOP')
        with patch.object(u,'_metadata',side_effect=validate), \
                self.assertRaisesRegex(RuntimeError,'AFTER_FULL_VALIDATION_STOP'):
            u.authenticated_id_base(self.old,guard=guard,charge=self.charge,limits=self.limits)
        self.assertFalse(u._METADATA_PROOFS)

    def test_metadata_proof_never_caches_a_failed_exit_or_a_callers_dictionary(self):
        u._METADATA_PROOFS.clear();self.addCleanup(u._METADATA_PROOFS.clear)
        failed=[False]
        def guard():
            if failed[0]:raise RuntimeError('GENERATED_EXIT_STOP')
        with self.assertRaisesRegex(RuntimeError,'GENERATED_EXIT_STOP'):
            with u._locator(self.old,limits=self.limits,guard=guard,charge=self.charge) as (_,metadata,_):
                metadata['events']=999;failed[0]=True
        self.assertFalse(u._METADATA_PROOFS);failed[0]=False
        with u._locator(self.old,limits=self.limits,guard=guard,charge=self.charge) as (_,metadata,_):
            self.assertEqual(metadata['events'],1);metadata['events']=999
        with u._locator(self.old,limits=self.limits,guard=guard,charge=self.charge) as (_,metadata,_):
            self.assertEqual(metadata['events'],1)

    def test_one_minute_and_utc_daily_native_series_remain_distinct(self):
        incoming = self.locator('daily', row_id=10, event=86400000, bar='1Dutc')
        report = self.union(incoming=incoming)
        with sqlite3.connect(self.root/'union.sqlite') as db:
            self.assertEqual(list(db.execute('SELECT id,bar,rows FROM series ORDER BY id')),
                             [(5, '1m', 1), (6, '1Dutc', 1)])
        self.assertEqual(report['series'], 2)

    def test_old_only_rfq_package_leg_and_mixed_underlying_are_not_filtered(self):
        old = self.locator('rfq-old', parts=[
            (2, 'crypto/okx/liquidity/rfq/package.parquet', 'a'*64, 100, 1),
            (7, 'crypto/okx/liquidity/rfq/legs.parquet', 'b'*64, 100, 2)], series=[
            (1, 'rfq_package', 'ETH_PACKAGE', '', 1, 120000, 120000),
            (2, 'rfq_leg', 'ETH-USDT', '', 1, 120000, 120000),
            (3, 'rfq_leg', 'BTC-USD-261225-50000-C', '', 1, 120000, 120000)], events=[
            (2, 1, 120000, 2, 100, b'a'*32), (6, 2, 120000, 7, 100, b'b'*32),
            (9, 3, 120000, 7, 100, b'c'*32)])
        report = self.union(original=old, base=self.base(old))
        with sqlite3.connect(self.root/'union.sqlite') as db:
            self.assertEqual(list(db.execute('SELECT row_id FROM events WHERE row_id<=9 ORDER BY row_id')),
                             [(2,), (6,), (9,)])
            self.assertEqual(db.execute("SELECT instrument FROM series WHERE id=3").fetchone(),
                             ('BTC-USD-261225-50000-C',))
        self.assertEqual(report['old_events_preserved'], 3)
        self.assertTrue(report['rfq_package_and_native_readback_audit_still_required'])

    def test_restarted_store_ids_cannot_be_fixed_by_metadata_renumbering(self):
        incoming = self.locator('restarted', row_id=1)
        with self.assertRaisesRegex(ValueError, 'ALLOCATE_DISJOINT_IDS_BEFORE_NEW_PARQUET'):
            self.union(incoming=incoming)
        self.assertFalse((self.root/'union.sqlite').exists())

    def test_incoming_path_collision_fails_instead_of_rebinding_or_dropping(self):
        incoming = self.mutate(self.incoming, 'UPDATE parts SET path=?',
                               ('crypto/okx/liquidity/snapshot=old/part.parquet',))
        with self.assertRaisesRegex(ValueError, 'NO_DUPLICATE_PATH_DROP'):
            self.union(incoming=incoming)
        self.assertTrue((self.root/'union.sqlite').exists())  # retained failure evidence

    def test_current_base_descriptor_or_index_cannot_be_silently_repinned(self):
        base = self.base()
        for changed in (replace(base, original_descriptor_sha256='f'*64),
                        replace(base, original_index_sha256='f'*64)):
            with self.subTest(base=changed), self.assertRaisesRegex(ValueError, 'NO_REPIN'):
                self.union(base=changed)
        with self.assertRaisesRegex(ValueError, 'ALLOCATE_DISJOINT_IDS'):
            self.union(base=replace(base, original_max_row_id=8, original_indexed_max_row_id=8))

    def test_bad_hash_bytes_descriptor_and_symlink_are_refused(self):
        link = self.root/'linked.sqlite'; link.symlink_to(self.old.path)
        for pin, reason in ((replace(self.old, sha256='f'*64), 'SHA256|INDEX_BINDING'),
                            (replace(self.old, bytes=self.old.bytes+1), 'INDEX_BYTES|INDEX_BINDING'),
                            (replace(self.old, descriptor_sha256='not-a-sha'), 'EXACT_INPUT_PINS'),
                            (replace(self.old, path=link), 'PHYSICAL_PINNED_INDEX')):
            with self.subTest(reason=reason), self.assertRaisesRegex(ValueError, reason):
                self.base(pin)

    def test_actual_index_mutation_with_unchanged_descriptor_pin_is_refused(self):
        with sqlite3.connect(self.old.path) as db:
            db.execute('UPDATE events SET revision=?', (b'z'*32,))
        with self.assertRaisesRegex(ValueError, 'PINNED_INDEX_SHA256'):
            self.base(self.old)

    def test_fifo_nonregular_input_is_opened_nonblocking_and_refused(self):
        path = self.root/'fifo.sqlite'; os.mkfifo(path)
        pin = replace(self.old, path=path)
        with patch.object(u.os, 'open', wraps=os.open) as opened:
            with self.assertRaisesRegex(ValueError, 'EXACT_PINNED_INDEX_BYTES'):
                self.base(pin)
        self.assertTrue(opened.call_args[0][1] & os.O_NONBLOCK)

    def test_all_uncheckpointed_or_dangling_sidecars_are_refused(self):
        for suffix in ('-wal', '-shm', '-journal'):
            with self.subTest(suffix=suffix):
                old = self.locator('sidecar'+suffix)
                Path(str(old.path)+suffix).symlink_to(self.root/'missing')
                with self.assertRaisesRegex(ValueError, 'REFUSES_ALL_SIDECARS'):
                    self.base(old)

    def test_same_bytes_replaced_inode_during_hash_is_not_trusted(self):
        self.base()  # Also exercise the fully rehashed cached-proof path.
        replacement = self.root/'replacement.sqlite'; replacement.write_bytes(self.old.path.read_bytes())
        calls = 0
        def guard():
            nonlocal calls
            calls += 1
            if calls == 3:
                replacement.replace(self.old.path)
        with self.assertRaisesRegex(ValueError, 'IDENTITY_CHANGED'):
            u.authenticated_id_base(self.old, guard=guard, charge=self.charge, limits=self.limits)

    def test_schema_drift_and_missing_original_indexes_fail_closed(self):
        for name, sql in (('extra', 'CREATE TABLE private(payload BLOB)'),
                          ('sqlite-prefix', 'CREATE TABLE sqliteXextra(payload BLOB)'),
                          ('trigger', 'CREATE TRIGGER bad AFTER INSERT ON parts BEGIN DELETE FROM events; END'),
                          ('no-range', 'DROP INDEX event_range')):
            old = self.locator('schema-'+name); old = self.mutate(old, sql)
            with self.subTest(name=name), self.assertRaisesRegex(ValueError, 'PUBLIC_TABLES|INDEXED_BOUNDED'):
                self.base(old)

    def test_part_and_series_summaries_are_full_event_reconciled(self):
        for name, sql, reason in (
                ('part', 'UPDATE parts SET rows=2', 'PART_ALL_EVENT_COUNT'),
                ('series', 'UPDATE series SET rows=2', 'SERIES_ALL_EVENT_SUMMARY'),
                ('timestamp', 'UPDATE series SET last_ms=180000', 'SERIES_ALL_EVENT_SUMMARY'),
                ('path', "UPDATE parts SET path='../private/ledger.sqlite'", 'PUBLIC_PATH'),
                ('sample', "UPDATE series SET dataset='nitro_sample_book_l5'", 'EXPLICIT_NATIVE_SERIES'),
                ('bar', "UPDATE series SET bar='1D'", 'EXPLICIT_NATIVE_SERIES'),
                ('revision', "UPDATE events SET revision=x'00'", 'ALL_EVENT_TYPES')):
            old = self.locator('bad-'+name); old = self.mutate(old, sql)
            with self.subTest(name=name), self.assertRaisesRegex(ValueError, reason):
                self.base(old)

    def test_orphan_empty_mixed_dataset_and_unaligned_candle_metadata_refused(self):
        cases = [
            ('empty', 'DELETE FROM events', (), 'CARDINALITY'),
            ('orphan', 'UPDATE events SET series_id=999', (), 'DATASET_PER_PART|SUMMARY|ORPHAN'),
            ('unaligned', 'UPDATE events SET event_ms=120001', (), 'SUMMARY|NATIVE_1M')]
        for name, sql, args, reason in cases:
            old = self.locator('invalid-'+name); old = self.mutate(old, sql, args)
            with self.subTest(name=name), self.assertRaisesRegex(ValueError, reason):
                self.base(old)
        old = self.locator('mixed', parts=[(1, 'crypto/okx/liquidity/mixed.parquet', 'a'*64, 100, 2)],
            series=[(1, 'rfq_package', 'ETH_PACKAGE', '', 1, 120000, 120000),
                    (2, 'rfq_leg', 'ETH-USDT', '', 1, 120000, 120000)],
            events=[(8, 1, 120000, 1, 100, b'a'*32), (9, 2, 120000, 1, 100, b'b'*32)])
        with self.assertRaisesRegex(ValueError, 'ONE_NATIVE_DATASET_PER_PART'):
            self.base(old)

    def test_union_total_limits_and_existing_destination_are_enforced(self):
        with self.assertRaisesRegex(ValueError, 'TOTAL_CARDINALITY'):
            self.union(limits=replace(self.limits, events=1))
        with self.assertRaisesRegex(ValueError, 'NEW_PHYSICAL_DESTINATION'):
            self.union(destination=self.old.path)
        many = self.locator('too-many', parts=[
            (1, 'crypto/okx/liquidity/a.parquet', 'a'*64, 100, 1),
            (2, 'crypto/okx/liquidity/b.parquet', 'a'*64, 100, 1)],
            series=[(1, 'nitro_trade', 'ETH-A_ETH-B', '', 2, 120000, 180000)],
            events=[(8, 1, 120000, 1, 100, b'a'*32), (9, 1, 180000, 2, 100, b'b'*32)])
        with self.assertRaisesRegex(ValueError, 'METADATA_CARDINALITY_CAP'):
            u.authenticated_id_base(many, guard=self.guard, charge=self.charge,
                                    limits=replace(self.limits, parts=1))

    def test_stream_uses_bounded_fetchmany_and_closes_cursor(self):
        class Cursor:
            def __init__(self): self.calls = []; self.values = [1, 2, 3]; self.closed = False
            def fetchmany(self, size):
                self.calls.append(size); chunk = self.values[:size]; self.values = self.values[size:]; return chunk
            def close(self): self.closed = True
        class Database:
            def __init__(self): self.cursor = Cursor()
            def execute(self, *args): return self.cursor
        db = Database()
        self.assertEqual(list(u._stream(db, 'fixed sql', (), limits=self.limits, guard=self.guard)), [1, 2, 3])
        self.assertEqual(db.cursor.calls, [2, 2, 2]); self.assertTrue(db.cursor.closed)

    def test_allocator_starts_above_original_max_before_any_materialization(self):
        store = self.store(); base = self.prepare(store)
        report = self.append(store, base, [self.row(), self.row('other', event=240000)])
        self.assertEqual(list(store.db.execute('SELECT id,part FROM records ORDER BY id')), [(10, None), (11, None)])
        self.assertEqual((report['first_new_row_id'], report['last_new_row_id']), (10, 11))
        self.assertEqual(report['inserted_rows'], 2)
        self.assertEqual(self.prepare(store), base)  # exact retained binding, not a reset
        self.append(store, base, [self.row('third', event=300000)])
        self.assertEqual(store.db.execute('SELECT max(id) FROM records').fetchone(), (12,))

    def test_allocator_authenticates_the_actual_original_pin_itself(self):
        store = self.store()
        with self.assertRaisesRegex(ValueError, 'SHA256|INDEX_BINDING'):
            self.prepare(store, replace(self.old, sha256='f'*64))
        self.assertIsNone(store.db.execute('SELECT v FROM meta WHERE k=?', (u.ALLOCATOR_KEY,)).fetchone())

    def test_exact_repeat_provenance_is_reported_without_spending_an_id(self):
        store = self.store(); base = self.prepare(store); original = self.row()
        self.append(store, base, [original])
        repeated = dict(original, received_ts_ms=300000, ingested_ts_ms=300000, source_sha256='f'*64, source_row=9)
        report = self.append(store, base, [repeated])
        self.assertEqual(report['exact_repeats_reported'], 1)
        self.assertEqual(report['inserted_rows'], 0); self.assertIsNone(report['first_new_row_id'])
        self.assertEqual(store.db.execute('SELECT count(*),max(id) FROM records').fetchone(), (1, 10))

    def test_append_retains_financial_revision_and_original_exact_numeric_payload(self):
        store = self.store(); base = self.prepare(store); row = self.row()
        self.append(store, base, [row]); changed = dict(row, quantity='2.000000000000000001')
        report = self.append(store, base, [changed])
        self.assertEqual(report['financial_revision_rows_retained'], 1)
        values = list(store.db.execute('SELECT id,payload FROM records ORDER BY id'))
        self.assertEqual([rowid for rowid, _ in values], [10, 11])
        self.assertEqual(json.loads(values[0][1])['quantity'], '1.000000000000000001')
        self.assertEqual(json.loads(values[1][1])['quantity'], '2.000000000000000001')

    def test_complete_mixed_underlying_rfq_package_commits_atomically(self):
        store = self.store(); base = self.prepare(store)
        report = self.append(store, base, self.rfq(), state_key='rfq_history', state={'cursor': '456'})
        self.assertEqual(report['inserted_rows'], 3)
        self.assertEqual(list(store.db.execute('SELECT id,dataset,instrument FROM records ORDER BY id')),
            [(10, 'rfq_package', 'ETH_PACKAGE'), (11, 'rfq_leg', 'ETH-USDT'),
             (12, 'rfq_leg', 'BTC-USD-261225-50000-C')])
        self.assertEqual(store.get('rfq_history'), {'cursor': '456'})

    def test_split_or_orphan_rfq_groups_and_inconsistent_leg_identity_refused(self):
        store = self.store(); base = self.prepare(store); rows = self.rfq()
        bad_leg = deepcopy(rows); bad_leg[2]['parent_id'] = 'another'
        for batch in ([rows[0]], rows[1:], rows[:2], bad_leg):
            with self.subTest(batch=len(batch)), self.assertRaisesRegex(ValueError, 'RFQ'):
                self.append(store, base, batch)
        self.assertEqual(store.db.execute('SELECT count(*) FROM records').fetchone(), (0,))

    def test_actual_original_normalizers_preserve_1m_and_1Dutc_semantics(self):
        store = self.store(); base = self.prepare(store)
        minute = candle_rows([['120000', '-1', '2', '-2', '1', '3', '1']],
            'ETH-USDT_ETH-USDT-SWAP', '1m', 200000, 'a'*64)
        daily = candle_rows([['86400000', '-1', '2', '-2', '1', '3', '1']],
            'ETH-USDT_ETH-USDT-SWAP', '1Dutc', 3*86400000, 'b'*64)
        self.append(store, base, minute+daily)
        values = [json.loads(r[0]) for r in store.db.execute('SELECT payload FROM records ORDER BY id')]
        self.assertEqual([v['bar'] for v in values], ['1m', '1Dutc'])
        self.assertEqual([v['close_ts_ms'] for v in values], [180000, 172800000])
        for invalid in (dict(minute[0], bar='1D'), dict(minute[0], event_ts_ms=120001)):
            with self.assertRaisesRegex(ValueError, 'EXPLICIT_NATIVE'):
                self.append(store, base, [invalid])

    def test_allocator_refuses_preexisting_records_or_materialized_parts(self):
        store = self.store(); store.commit([self.row()])
        with self.assertRaisesRegex(ValueError, 'BEFORE_FIRST_RECORD_OR_MATERIALIZATION'):
            self.prepare(store)
        other = self.store('materialized')
        with other.db:
            other.db.execute("INSERT INTO parts VALUES('generated','a',1,1,'{}')")
        with self.assertRaisesRegex(ValueError, 'BEFORE_FIRST_RECORD_OR_MATERIALIZATION'):
            self.prepare(other)

    def test_untracked_legacy_auto_insert_deleted_row_and_changed_base_refused(self):
        for mode in ('auto', 'delete', 'base'):
            with self.subTest(mode=mode):
                store = self.store(mode); base = self.prepare(store)
                self.append(store, base, [self.row()])
                if mode == 'auto':
                    store.commit([self.row('legacy')])
                elif mode == 'delete':
                    with store.db: store.db.execute('DELETE FROM records')
                else:
                    base = replace(base, original_descriptor_sha256='f'*64)
                with self.assertRaisesRegex(ValueError, 'NO_UNTRACKED|NO_REPIN'):
                    self.append(store, base, [self.row('new')])

    def test_guard_failure_rolls_back_all_ids_rows_and_cursor(self):
        store = self.store(); base = self.prepare(store); before = store.get(u.ALLOCATOR_KEY); calls = 0
        def guard():
            nonlocal calls
            calls += 1
            if calls == 3: raise RuntimeError('generated guard stop before commit')
        with self.assertRaisesRegex(RuntimeError, 'guard stop'):
            u.append_records(store, base, self.rfq(), guard=guard, state_key='rfq_history', state={'cursor': '456'})
        self.assertEqual(store.db.execute('SELECT count(*) FROM records').fetchone(), (0,))
        self.assertEqual(store.get(u.ALLOCATOR_KEY), before); self.assertIsNone(store.get('rfq_history'))
        self.assertFalse(store.db.in_transaction)

    def test_capture_counters_and_packet_identity_cannot_be_used_as_cursor_keys(self):
        store = self.store(); base = self.prepare(store)
        for key in (u.ALLOCATOR_KEY, 'packet_identity', 'started', 'network_charged', 'last_request', 'ws_connections'):
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, 'CANNOT_RESET'):
                self.append(store, base, [self.row()], state_key=key, state=0)

    def test_missing_allocator_existing_transaction_and_batch_bounds_refused(self):
        store = self.store(); base = self.base()
        with self.assertRaisesRegex(ValueError, 'PREPARE_ALLOCATOR'):
            self.append(store, base, [self.row()])
        base = self.prepare(store)
        for rows in ([], [self.row()]*16385):
            with self.assertRaisesRegex(ValueError, 'BOUNDED_WHOLE_SOURCE_BATCH'):
                self.append(store, base, rows)
        store.db.execute('BEGIN')
        with self.assertRaisesRegex(ValueError, 'OWN_STOPPED_TRANSACTION'):
            self.append(store, base, [self.row()])
        store.db.rollback()

    def test_allocator_never_falls_back_to_sqlite_random_ids_on_exhaustion(self):
        original = self.locator('end-of-id-space', row_id=u.I64-1)
        store = self.store(); base = self.prepare(store, original)
        with self.assertRaisesRegex(ValueError, 'ID_SPACE_EXHAUSTED'):
            self.append(store, base, [self.row()])
        self.assertEqual(store.db.execute('SELECT count(*) FROM records').fetchone(), (0,))


if __name__ == '__main__':
    unittest.main()
