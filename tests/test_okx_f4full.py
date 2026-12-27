"""FULL recovery generated contracts; never actual runtime/market evidence."""
import copy
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
from tools.okx_overnight import f4full_authority as a, f4full_manifest as m
from tools.okx_overnight import f4r_context as c, f_finish_budget as f, n04_budget as d


def manifest():
    value={key:None for key in m.ROOT_KEYS}
    value.update(status='pass',updated_at='2026-11-19T01:12:26+00:00',
        datasets=[dict(dataset_id=key) for key in m.IDS],schema_version=1)
    value['datasets'][5]={key:None for key in m.AUDIT_KEYS}
    value['datasets'][5].update(dataset_id='binance_daily_matrix',audit_sha256='a'*64)
    return value


def encoded(value): return json.dumps(value,separators=(',',':')).encode()


class Manifest(unittest.TestCase):
    def setUp(self):
        self.old=manifest();self.new=copy.deepcopy(self.old)
        self.new['updated_at']='2026-11-20T01:12:19+00:00'
        self.new['datasets'][5]['audit_sha256']='b'*64

    def compare(self,old=None,new=None):
        old=encoded(self.old) if old is None else old
        new=encoded(self.new) if new is None else new
        return m.compare(old,new,old_pin=m.sha(old),new_pin=m.sha(new))

    def test_exact_two_leaf_diff_not_arbitrary_latest(self):
        value=self.compare()
        self.assertEqual({tuple(p) for p in value['changed_paths']},m.ALLOWED)
        self.assertFalse(value['canonical_manifest_written'])
        self.assertFalse(value['initial_approved_transition'])
        self.assertTrue(value['full_json_compared'])

    def test_audit_only_or_clock_only_is_narrow_not_a_release(self):
        self.new['updated_at']=self.old['updated_at']
        self.assertEqual(self.compare()['changed_paths'],[['datasets',5,'audit_sha256']])
        self.new=copy.deepcopy(self.old);self.new['updated_at']='2026-11-20T01:12:19+00:00'
        self.assertEqual(self.compare()['changed_paths'],[['updated_at']])

    def test_same_bytes_or_wrong_pin_not_a_transition(self):
        with self.assertRaises((ValueError,f.Refused)):self.compare(new=encoded(self.old))
        with self.assertRaises((ValueError,f.Refused)):m.compare(encoded(self.old),encoded(self.new),
            old_pin='c'*64,new_pin=m.sha(encoded(self.new)))

    def test_all_okx_entries_and_non_audit_fields_cannot_change(self):
        for index in (0,4,5,11,12,13,14,15,16,17,18):
            for field in ('dataset_id','release_index_reference','status'):
                with self.subTest(index=index,field=field):
                    value=copy.deepcopy(self.new);value['datasets'][index][field]='DRIFT'
                    with self.assertRaises((ValueError,f.Refused)):self.compare(new=encoded(value))

    def test_structure_unknown_keys_list_order_and_length_refuse(self):
        changes=[]
        value=copy.deepcopy(self.new);value['unknown']=True;changes.append(value)
        value=copy.deepcopy(self.new);value['datasets'].reverse();changes.append(value)
        value=copy.deepcopy(self.new);value['datasets'].pop();changes.append(value)
        value=copy.deepcopy(self.new);value['git']={'unknown':1};changes.append(value)
        for value in changes:
            with self.assertRaises((ValueError,f.Refused)):self.compare(new=encoded(value))

    def test_types_bool_int_and_invalid_audit_hash_refuse(self):
        for key in ('schema_version','status'):
            value=copy.deepcopy(self.new);value[key]=True
            with self.assertRaises((ValueError,f.Refused)):self.compare(new=encoded(value))
        for audit in (True,None,1,'F'*64,'a'*63,'../payload'):
            value=copy.deepcopy(self.new);value['datasets'][5]['audit_sha256']=audit
            with self.assertRaises((ValueError,f.Refused)):self.compare(new=encoded(value))

    def test_nested_duplicate_keys_nonfinite_and_invalid_json_refuse(self):
        raw=encoded(self.new)
        for broken in (raw.replace(b'"status":"pass"',b'"status":"pass","status":"pass"'),
                raw.replace(b'"audit_sha256":"'+b'b'*64+b'"',
                    b'"audit_sha256":"'+b'b'*64+b'","audit_sha256":"'+b'b'*64+b'"'),
                raw.replace(b'"git":null',b'"git":NaN'),b'\xff',b'{'):
            with self.assertRaises((ValueError,f.Refused)):self.compare(new=broken)

    def test_utc_time_and_bounded_raw_complexity(self):
        for stamp in (True,'2026-11-20','2026-11-20T01:12:19+07:00','bad'):
            value=copy.deepcopy(self.new);value['updated_at']=stamp
            with self.assertRaises((ValueError,f.Refused)):self.compare(new=encoded(value))
        for raw in (b'',b' '*(m.MAX_BYTES+1),b'['*40+b'null'+b']'*40):
            with self.assertRaises((ValueError,f.Refused)):m.strict(raw)

    def test_initial_bridge_requires_exact_approved_bytes_not_generated_fixture(self):
        old,new=encoded(self.old),encoded(self.new)
        with self.assertRaises((ValueError,f.Refused)):m.compare(old,new,old_pin=m.sha(old),new_pin=m.sha(new),initial=True)

    def test_receipt_requires_clean_pre_work_and_original_binding(self):
        diff=self.compare()
        args=dict(source_sha256='a'*64,binding='b'*64,verified_ms=100,
            previous_receipt_sha256='c'*64,pending_work=0,work_started=False)
        value=m.checkpoint_receipt(diff,**args)
        self.assertFalse(value['worker_retry_authorized'])
        for change in (dict(pending_work=1),dict(pending_work=False),dict(work_started=True),
                dict(verified_ms=True),dict(binding='bad')):
            with self.assertRaises((ValueError,f.Refused)):m.checkpoint_receipt(diff,**dict(args,**change))


class CycleCacheFailure(unittest.TestCase):
    def caches(self):
        from tools.okx_overnight import f_finish_f4_public as venue
        from tools.okx_overnight import f_finish_f4_history_public as history
        directory=tempfile.TemporaryDirectory();self.addCleanup(directory.cleanup)
        root=Path(directory.name).resolve();(root/'_primus_metadata').mkdir()
        raw=b'{"datasets":[]}'
        (root/'_primus_metadata/release_manifest.json').write_bytes(raw)
        args=dict(manifest_sha256=m.sha(raw),guard=lambda:None,charge=lambda *a:None)
        return root,[(module,klass(root,**args)) for module,klass in
            ((venue,venue.CycleReaders),(history,history.PublicHistory))]

    def test_cycle_checks_do_not_rehash_global_manifest_but_close_does(self):
        _,caches=self.caches()
        for module,cache in caches:
            with patch.object(module,'pinned',wraps=module.pinned) as read:
                for n in range(100):cache.check()
                self.assertEqual(read.call_count,0)
                cache.close();self.assertEqual(read.call_count,1)
            self.assertTrue(cache.closed)

    def test_guard_failure_permanently_invalidates_every_cached_object(self):
        _,caches=self.caches()
        for _,cache in caches:
            cache.readers['generated']=object()
            def failed():raise RuntimeError('generated meter refusal')
            cache.guard=failed
            with self.assertRaises(RuntimeError):cache.check()
            self.assertTrue(cache.closed);self.assertFalse(cache.readers)
            cache.guard=lambda:None
            with self.assertRaises(ValueError):cache.check()
            cache.close()

    def test_manifest_mutation_fails_and_cannot_recover_by_restoring_bytes(self):
        root,caches=self.caches();path=root/'_primus_metadata/release_manifest.json'
        raw=path.read_bytes();path.write_bytes(raw+b' ')
        for _,cache in caches:
            with self.assertRaises(ValueError):cache.check()
            self.assertTrue(cache.closed);self.assertFalse(cache.references)
        path.write_bytes(raw)
        for _,cache in caches:
            with self.assertRaises(ValueError):cache.check()


class MatchingScratchPlan(unittest.TestCase):
    def test_actual_metadata_clones_fit_original_separate_scratch_cap(self):
        from tools.okx_overnight.f4full_measure import scratch_plan,MIB,GIB
        sizes=dict(liquidity=164716544,daily=135770112,minute=921600,metrics=32768)
        finite=scratch_plan('finite',sizes);ongoing=scratch_plan('ongoing',sizes)
        self.assertEqual(ongoing['working_metadata_clone_bytes'],2*sizes['liquidity']+sizes['daily'])
        self.assertLess(finite['scratch_planned_bytes'],GIB)
        self.assertLess(ongoing['scratch_planned_bytes'],GIB)
        self.assertFalse(ongoing['canonical_or_payload_copied'])
        with self.assertRaises(AssertionError):scratch_plan('finite',dict.fromkeys(sizes,256*MIB))
        with self.assertRaises(AssertionError):scratch_plan('ongoing',dict(sizes,daily=True))


class ProtectedMetadataAnchor(unittest.TestCase):
    """Generated immutable graph, NOT root/host or actual manifest evidence."""
    def setUp(self):
        from tools.okx_overnight import f4full_anchor as anchor
        self.anchor=anchor;self.root=Path('/generated-protected-control')
        change=patch.dict(os.environ,{c.KEY:c.FULL_UNIVERSE_NAME})
        change.start();self.addCleanup(change.stop)
        self.old=manifest();self.old_raw=encoded(self.old);pin=m.sha(self.old_raw)
        self.config=dict(manifest_sha256=pin,commissioning_certificate_sha256='c'*64,
            source_zip_sha256='d'*64,accepted_control_sha256='e'*64,
            activation_binding='f'*64,scope_sha256='a'*64)
        self.chain=dict(schema='HMD_F4_ONGOING_FRONTIER_V1',initial_manifest_sha256=pin,
            current_manifest_sha256=pin,certificate_sha256='c'*64,previous_cycle=None,
            publication_sha256=None,settlement_sha256=None)
        self.objects={anchor.object_path(self.root,pin,'manifest'):self.old_raw}
        self.new=copy.deepcopy(self.old)
        self.new['updated_at']='2026-11-20T01:12:19+00:00'
        self.new['datasets'][5]['audit_sha256']='b'*64

    def read(self,path,cap):
        raw=self.objects[path];self.assertLessEqual(len(raw),cap);return raw

    def put(self,path,raw):
        if path in self.objects:self.assertEqual(self.objects[path],raw)
        self.objects[path]=raw

    def transition(self,*,chain=None,value=None,clean=lambda:True):
        return self.anchor.transition(self.root,chain or self.chain,self.config,
            encoded(value or self.new),read=self.read,put=self.put,clean=clean,now_ms=100)

    def verify(self,chain):
        return self.anchor.verify(self.root,chain,self.config,read=self.read)

    def test_exact_transition_preserves_cursors_and_full_old_new_bytes(self):
        after=self.transition()
        self.assertEqual(self.verify(after),encoded(self.new))
        self.assertEqual(after,{**self.chain,'current_manifest_sha256':m.sha(encoded(self.new)),
            'metadata_anchor_sha256':after['metadata_anchor_sha256']})
        self.assertEqual(self.objects[self.anchor.object_path(self.root,
            self.chain['current_manifest_sha256'],'manifest')],self.old_raw)
        receipt=json.loads(self.objects[self.anchor.object_path(self.root,
            after['metadata_anchor_sha256'],'json')])
        self.assertFalse(receipt['checkpoint']['work_started'])
        self.assertFalse(receipt['checkpoint']['worker_retry_authorized'])

    def test_pending_work_refuses_before_evidence_and_cannot_admit(self):
        old=dict(self.objects)
        with self.assertRaises(f.Refused):self.transition(clean=lambda:False)
        self.assertEqual(self.objects,old);self.assertNotIn('metadata_anchor_sha256',self.chain)

    def test_work_begins_during_evidence_leaves_evidence_not_new_frontier(self):
        checks=iter((True,False))
        with self.assertRaises(f.Refused):self.transition(clean=lambda:next(checks))
        self.assertGreater(len(self.objects),1)
        self.assertEqual(self.verify(self.chain),self.old_raw)

    def test_external_okx_or_schema_change_refuses_before_writes(self):
        for index in (0,5,11,12,13,14,15,16,17,18):
            bad=copy.deepcopy(self.new);bad['datasets'][index]['payload_reference']='unknown'
            with self.assertRaises(f.Refused):self.transition(value=bad)
            self.assertEqual(len(self.objects),1)

    def test_source_control_binding_or_receipt_type_tamper_refuses(self):
        after=self.transition();path=self.anchor.object_path(self.root,after['metadata_anchor_sha256'],'json')
        original=json.loads(self.objects[path])
        for change in ('source','binding','pending','work','unknown'):
            body=copy.deepcopy(original)
            if change=='source':body['checkpoint']['source_sha256']='0'*64
            elif change=='binding':body['checkpoint']['binding']='0'*64
            elif change=='pending':body['checkpoint']['pending_work']=False
            elif change=='work':body['checkpoint']['work_started']=True
            else:body['unknown']=1
            raw=encoded(body);head=m.sha(raw);self.objects[self.anchor.object_path(self.root,head,'json')]=raw
            with self.assertRaises(f.Refused):self.verify(dict(after,metadata_anchor_sha256=head))

    def test_missing_or_replaced_anchor_bytes_fail_closed(self):
        after=self.transition();pin=after['current_manifest_sha256']
        self.objects[self.anchor.object_path(self.root,pin,'manifest')]=b'{}'
        with self.assertRaises(f.Refused):self.verify(after)

    def test_same_previous_cycle_cannot_smuggle_cursor_or_publication(self):
        after=self.transition()
        with self.assertRaises((ValueError,f.Refused)):
            self.verify(dict(after,publication_sha256='b'*64))

    def test_consecutive_metadata_chain_is_bounded_and_not_a_new_work(self):
        after=self.transition();new=copy.deepcopy(self.new)
        new['updated_at']='2026-11-21T01:12:19+00:00'
        newer=self.transition(chain=after,value=new)
        self.assertEqual(self.verify(newer),encoded(new))
        self.assertIsNone(newer['previous_cycle'])
        with patch.object(self.anchor,'MAX_CHAIN',1):
            with self.assertRaises(f.Refused):self.verify(newer)

    def test_own_cas_then_metadata_is_not_original_six_entry_repin(self):
        after=self.transition();own=copy.deepcopy(self.new)
        own['datasets'][18]['release_index_reference']={'sha256':'0'*64}
        raw=encoded(own);pin=m.sha(raw);self.put(self.anchor.object_path(self.root,pin,'manifest'),raw)
        published=dict(after,current_manifest_sha256=pin,previous_cycle='1'*64,
            publication_sha256='2'*64,settlement_sha256='3'*64)
        self.assertEqual(self.verify(published),raw)
        new=copy.deepcopy(own);new['updated_at']='2026-11-21T01:12:19+00:00'
        newer=self.transition(chain=published,value=new)
        self.assertEqual(self.verify(newer),encoded(new))
        self.assertEqual(newer['previous_cycle'],'1'*64)

    def test_other_context_cannot_accept_metadata_anchor_field(self):
        after=self.transition()
        from tools.okx_overnight.f4_production18_protocol import checked_frontier
        with patch.dict(os.environ,{c.KEY:c.JOURNAL_NAME}):
            with self.assertRaises((ValueError,f.Refused)):checked_frontier(after,self.config)


class Authority(unittest.TestCase):
    def setUp(self):
        from tests.test_okx_f4journal import JournalAuthority
        self.old=JournalAuthority();self.old.setUp();self.addCleanup(self.old.doCleanups)
        self.old.close();self.old.install();self.db=self.old.db;self.now=self.old.now+10
        f.reserve(self.db,binding=a.BINDING,token=a.OLD_FINITE,stage='F4',kind='WORKER',
            source_sha=a.OLD_SOURCE,budget=a.OLD_BUDGET,now_ms=self.now)
        self.card=b'generated FULL universe card'
        _,pin=a.parent.authority(self.db)
        for key,value in (('PARENT_SHA',pin),('PROPOSAL',m.sha(self.card))):
            task=patch.object(a,key,value);task.start();self.addCleanup(task.stop)

    def close(self):
        f.settle(self.db,binding=a.BINDING,token=a.OLD_FINITE,
            actual=dict(a.OLD_BUDGET,requests=0,response_bytes=0),
            outcome='FAILED',fault=a.FAULT,now_ms=self.now+1)

    def install(self):
        return a.install(self.db,proposal_raw=self.card,source_sha256='a'*64,
            closeout_proof_sha256='b'*64,manifest_bridge_sha256='c'*64,now_ms=self.now+2)

    def test_pending_predecessor_cannot_be_adopted(self):
        with self.assertRaises(f.Refused):self.install()
        self.assertFalse(a.exists(self.db))

    def test_full_debt_and_policy_unchanged_only_exact_caps_append(self):
        self.close();before=f.status(self.db,binding=a.BINDING,now_ms=self.now+2)
        self.install();after=f.status(self.db,binding=a.BINDING,now_ms=self.now+3)
        self.assertEqual(before['charged'],after['charged'])
        self.assertEqual(before['policy_sha256'],after['policy_sha256'])
        self.assertEqual(after['caps'],dict(f.CAPS,read_bytes=2432*f.GIB))
        self.assertEqual(after['effective_stage_caps']['F4'],a.STAGE_CAP)
        self.assertEqual(after['charged']['requests'],2)  #Retained stage5 actual GETs.
        self.assertEqual(f.CAPS['read_bytes'],2048*f.GIB)

    def test_only_one_exact_seventh_worker_no_retry_or_blanket_right(self):
        self.close();self.install()
        with self.assertRaises(f.Refused):f.reserve(self.db,binding=a.BINDING,token='e'*64,
            stage='F4',kind='WORKER',source_sha='d'*64,budget=f.costs(),now_ms=self.now+3)
        f.reserve(self.db,binding=a.BINDING,token=a.WORKER_TOKEN,stage='F4',kind='WORKER',
            source_sha='d'*64,budget=f.costs(cpu_millis=1),now_ms=self.now+3)
        f.settle(self.db,binding=a.BINDING,token=a.WORKER_TOKEN,actual=f.costs(cpu_millis=1),
            outcome='FAILED',fault='FIXTURE',now_ms=self.now+4)
        with self.assertRaises(f.Refused):f.reserve(self.db,binding=a.BINDING,token='e'*64,
            stage='F4',kind='WORKER',source_sha='d'*64,budget=f.costs(),now_ms=self.now+5)

    def test_immutable_record_and_changed_traffic_debt_refuse(self):
        self.close();self.install()
        with self.assertRaises(sqlite3.IntegrityError):self.db.execute('DELETE FROM '+a.TABLE)
        self.db.execute('UPDATE reservations SET gets=1 WHERE token=?',(a.OLD_FINITE,))
        with self.assertRaises(f.Refused):f.effective_caps(self.db)

    def test_card_caps_full_prep_and_fixed_clocks(self):
        self.assertEqual(a.CAPS['cpu_millis'],a.parent.CAPS['cpu_millis']+a.NEW['cpu_millis'])
        self.assertEqual(a.CAPS['read_bytes'],a.parent.CAPS['read_bytes']+a.NEW['read_bytes'])
        self.assertEqual(a.WHOLE_READ_CAP,a.parent.WHOLE_READ_CAP+208*f.GIB)
        self.assertEqual(a.PREP_END,1795204800);self.assertEqual(a.DEADLINE,1795316400)
        self.assertEqual(a.PREP['cpu_millis'],3500000)
        self.assertEqual(a.expected()['allowed_native_pairs'],[[44,45],[46,47]])
        self.assertFalse(a.expected()['phase_fences_increased'])


class Context(unittest.TestCase):
    def test_new_paths_and_profiles_are_explicit_not_stage6(self):
        for name,pair in ((c.FULL_UNIVERSE_NAME,('native-44-2g','native-45-1g')),
                (c.FULL_UNIVERSE_CORRECTED_NAME,('native-46-2g','native-47-1g'))):
            with patch.dict(os.environ,{c.KEY:name}):
                value=c.context();self.assertEqual(value['stage_name'],'f4-stage-7')
                self.assertEqual(value['native_pair'],pair);self.assertEqual(value['manifest'],a.MANIFEST)
                self.assertEqual(c.authority_module(name),a)
                self.assertEqual(c.stage_pattern(),'f4-stage-[1-7]')
                self.assertIn('f4-stage-7',c.allocation_stages())
                self.assertEqual(c.expanded_cap(),6*1024**2)

    def test_fresh_imports_join_names_and_actual_system_metadata(self):
        code='''
from tools.okx_overnight import f4r_context as c, f4now_day as day, f4now_waiter as waiter
from tools.okx_overnight import f4_production18_runtime as r, f4_production18_native as n, f4_m5_precreate as p
assert day.a.__name__.endswith('.f4full_authority')
assert day.TABLE=='f4_full_universe_shared_authority_20261120'
assert r.STAGE.name=='f4-stage-7'
assert r.container_name('canary')=='primus-hmd-okx-f4-full-stage7-canary'
assert waiter.UNIT=='primus-hmd-okx-f4-full-waiter-20261119.service'
assert n.folder_for(44,2).name=='native-44-2g'
assert n.folder_for(47,1).name=='native-47-1g'
assert p.FOLDER.name=='f4-full-precreate'
assert r.packet.WHOLE_CAPS['read_bytes']==6673305436160
'''
        subprocess.run([sys.executable,'-B','-c',code],check=True,timeout=20,
            env=dict(os.environ,**{c.KEY:c.FULL_UNIVERSE_NAME}))


class MatchingDensity(unittest.TestCase):
    def model(self):
        from tools.okx_overnight.f4_production18_phase import CAPS
        return dict(physical_venue_tails=541,native_plans=556,core_profiles=8,
            liquidity_union=dict(old_events_preserved=1361637),synthetic_events=1,
            synthetic_payload_files=0,whole_provider_dispatch_tested=False,provider_requests=0,
            worker_old_cumulative_bound=dict(cpu_limit_seconds=CAPS['worker_old'][0],
                read_limit_bytes=CAPS['worker_old'][1],cpu_seconds=80,read_bytes=1024**3,
                includes_freeze_allocator_and_one_union=True,bridge_source_phases_excluded=True,
                initialized_codec_reserve_bytes=512*1024**2))

    def test_bounded_measurement_cannot_qualify_full_finite(self):
        from tools.okx_overnight.f4full_measure import checked_payload
        checked_payload('finite',self.model())
        for key,value in (('physical_venue_tails',26),('native_plans',41),('core_profiles',4)):
            body=self.model();body[key]=value
            with self.assertRaises(AssertionError):checked_payload('finite',body)

    def test_cumulative_union_codec_and_original_fences_required(self):
        from tools.okx_overnight.f4full_measure import checked_payload
        for key,value in (('includes_freeze_allocator_and_one_union',False),
                ('cpu_limit_seconds',100),('read_limit_bytes',4*1024**3),
                ('cpu_seconds',93),('read_bytes',4*1024**3),('initialized_codec_reserve_bytes',0)):
            body=self.model();body['worker_old_cumulative_bound'][key]=value
            with self.assertRaises(AssertionError):checked_payload('finite',body)

    def test_native_profiles_distinct_offline_and_frozen_not_market(self):
        from tools.okx_overnight import f4full_measure as measure
        with patch.dict(os.environ,{c.KEY:c.FULL_UNIVERSE_NAME}):
            for mode,memory in (('finite',2*1024**3),('ongoing',1024**3)):
                argv=measure.command(mode,source=Path('/fixture/source.zip'),output=Path('/fixture/output'),
                    inventory=Path('/fixture/inventory.sqlite'),params=dict(source_zip_sha256='a'*64))
                self.assertEqual(argv[argv.index('--memory')+1],str(memory))
                self.assertEqual(argv[argv.index('--memory-swap')+1],str(memory))
                self.assertEqual(argv[argv.index('--network')+1],'none')
                self.assertIn('--read-only',argv)
                self.assertIn('type=bind,src='+str(c.CONTROL.parents[3]/'storage')+',dst=/canonical,readonly',argv)
                compile(argv[-1],'<matching-measurement-fixture>','exec')


class StoppedWork(unittest.TestCase):
    def setUp(self):
        from tools.okx_overnight import f4r_stop
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.shared=d.DailyLedger(Path(self.tmp.name)/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
            policy_digest=f4r_stop.SHARED_POLICY,now_ms=a.OLD_STARTED+10)
        self.addCleanup(self.shared.db.close);self.db=self.shared.db
        self.db.execute('INSERT INTO reservations VALUES(?,?,?,?,?,?,?,?,?,?,?)',
            (a.OLD_SHARED,a.OLD_STARTED//d.DAY,'work','a'*64,a.OLD_SOURCE,0,a.OLD_STARTED,
                a.OLD_STARTED+a.OLD_WORK['wall_millis']-60000,f.encoded(a.OLD_WORK).decode(),None,'PENDING'))
        row=dict(self.db.execute('SELECT * FROM reservations').fetchone())
        self.body=dict(proposal_sha256=a.PROPOSAL,container_id=a.OLD_CONTAINER,
            source_zip_sha256=a.OLD_SOURCE,stopped_ms=a.OLD_STOPPED,verified_ms=a.OLD_STOPPED+1,
            actual_GET=0,response_bytes=0,worker_exited_1_no_oom_restart_0=True,
            host_and_waiter_terminal=True,boot_id=a.OLD_BOOT_ID,
            shared_row_sha256=m.sha(f.encoded(row)))

    def register(self,body=None):
        from tools.okx_overnight.f4r_authority import immutable_record
        with f.transaction(self.db):return immutable_record(self.db,a.CLOSE,body or self.body)

    def test_full_reservation_retained_not_new_idle_wall_or_refund(self):
        pin=self.register()
        value=self.shared.settle(a.OLD_SHARED,actual=a.OLD_WORK,growth_bytes=123,
            now_ms=a.OLD_STARTED+a.OLD_WORK['wall_millis']+100000,stopped_work_proof_sha256=pin)
        self.assertEqual(value['status'],'SETTLED_ORIGINAL_DAY_NO_CARRY_CREDIT')
        row=self.db.execute('SELECT actual,state FROM reservations').fetchone()
        self.assertEqual(json.loads(row['actual']),a.OLD_WORK);self.assertEqual(row['state'],'SETTLED')

    def test_wrong_boot_or_refunded_debt_does_not_write_terminal(self):
        wrong=copy.deepcopy(self.body);wrong['boot_id']='another-boot';pin=self.register(wrong)
        with self.assertRaises(f.Refused):self.shared.settle(a.OLD_SHARED,actual=a.OLD_WORK,
            growth_bytes=0,now_ms=a.OLD_STOPPED+100,stopped_work_proof_sha256=pin)
        self.assertEqual(self.db.execute('SELECT state FROM reservations').fetchone()[0],'PENDING')
