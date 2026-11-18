"""Source-only fixed-phase fixtures; never real host/publication proof."""
from copy import deepcopy
import hashlib
import json
import os
from pathlib import Path
import signal
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from tools.okx_overnight import f4_production18_bounds as p


class ProductionBoundsTests(unittest.TestCase):
    def setUp(self):
        self.value=dict(cpu_millis=0,cgroup_cpu_millis=0,read_bytes=0,output_bytes=0,wall_millis=0)
        self.reads=patch.object(p,'usage',side_effect=lambda:dict(self.value));self.reads.start()
        self.handler=patch.object(p.signal,'getsignal',return_value=signal.SIG_DFL);self.handler.start()
        self.oldtimer=patch.object(p.signal,'getitimer',return_value=(0.0,0.0));self.oldtimer.start()
        self.setsignal=patch.object(p.signal,'signal');self.setsignal.start()
        self.settimer=patch.object(p.signal,'setitimer');self.timer=self.settimer.start()
        self.forward=[];self.phases=p.HostPhases(guard=lambda:None,charge=lambda *v:self.forward.append(v))

    def tearDown(self):
        self.assertEqual(p._ACTIVE,[])
        for item in (self.reads,self.handler,self.oldtimer,self.setsignal,self.settimer):item.stop()

    def test_reentered_phase_accumulates_without_reset_and_arms_kernel_cpu_stop(self):
        with self.phases.phase('controller') as phase:
            self.value['cpu_millis']=1000;self.value['read_bytes']=1000
            phase.guard()
        self.value['cpu_millis']=9000;self.value['read_bytes']=9000  # excluded real unit
        with self.phases.phase('controller') as phase:
            self.value['cpu_millis']=10000;self.value['read_bytes']=10000
        self.assertEqual(phase.measure()['cpu_millis'],2000)
        self.assertEqual(phase.measure()['read_bytes'],2000)
        arms=[call.args[1] for call in self.timer.call_args_list if call.args[1]]
        self.assertEqual(arms,[20.0,19.0])

    def test_projected_io_refuses_before_parent_charge_and_retains_failure(self):
        with self.assertRaises(ValueError):
            with self.phases.phase('placement') as phase:
                phase.charge('read_bytes',p.CAPS['placement']['read_bytes'])
        self.assertEqual(self.forward,[])
        with self.assertRaises(ValueError):self.phases.phase('placement').start()

    def test_actual_native_read_cpu_or_output_crossing_stops_before_next_operation(self):
        for key,amount in (('read_bytes',p.CAPS['controller']['read_bytes']),
                ('cgroup_cpu_millis',p.CAPS['controller']['cpu_millis']+1),
                ('output_bytes',p.CAPS['controller']['output_bytes'])):
            self.value={name:0 for name in self.value}
            phases=p.HostPhases(guard=lambda:None,charge=lambda *v:None)
            with self.subTest(key=key),self.assertRaises(ValueError):
                with phases.phase('controller') as phase:
                    self.value[key]=amount;phase.guard()

    def test_suspend_excludes_only_explicit_gap_and_restores_same_cumulative_phase(self):
        with self.phases.phase('controller') as phase:
            self.value['cpu_millis']=1000
            with self.phases.suspend():
                phase.guard();phase.charge('read_bytes',123)
                self.value['cpu_millis']=9000
            self.value['cpu_millis']=10000
        self.assertEqual(phase.measure()['cpu_millis'],2000)
        self.assertEqual(phase.measure()['read_bytes'],0)
        self.assertEqual(self.forward,[('read_bytes',123)])

    def test_existing_profile_timer_is_not_removed_and_failed_start_disarms_own_timer(self):
        with patch.object(p.signal,'getitimer',return_value=(1.0,0.0)):
            with self.assertRaises(ValueError):self.phases.phase('controller').start()
        self.assertEqual(p._ACTIVE,[])
        self.value['output_bytes']=0
        self.phases.phases['controller'].logical['output_bytes']=p.CAPS['controller']['output_bytes']
        with self.assertRaises(ValueError):self.phases.phase('controller').start()
        self.assertEqual(p._ACTIVE,[])
        self.assertEqual(self.timer.call_args.args,(signal.ITIMER_PROF,0))

    def native(self):
        def result(memory):return dict(status='PASS',source_zip_sha256='a'*64,
            report=dict(status='FROZEN_NATIVE_PASS_NOT_COMMISSIONING',source_zip_sha256='a'*64,
                failures=0,errors=0,skips=0,kernel=dict(cgroup={'memory.max':str(memory*1024**3)})))
        return {'1g':result(1),'2g':result(2)}

    def test_fixed_source_terms_need_both_matching_native_profiles_not_user_caps(self):
        values=self.native();terms=p.qualified_terms(values)
        self.assertEqual(set(terms),{'placement_acl_cas','controller_kernel_backoff',
            'scheduled_wait_heartbeat_alert','ongoing_integration_finalization'})
        self.assertEqual(terms['placement_acl_cas']['cost']['read_bytes'],560*p.MIB)
        self.assertEqual(terms['placement_acl_cas']['cost']['output_bytes'],530*p.MIB)
        self.assertEqual(terms['ongoing_integration_finalization']['cost']['read_bytes'],64*p.MIB)
        self.assertEqual(terms['ongoing_integration_finalization']['cost']['output_bytes'],6*p.MIB)
        for term in terms.values():
            self.assertEqual(set(term['cost']),set(p.FIELDS));self.assertTrue(term['qualified'])
        for key in ('source_zip_sha256','status'):
            bad=deepcopy(values);bad['1g'][key]='wrong'
            with self.subTest(key=key),self.assertRaises(ValueError):p.qualified_terms(bad)
        with self.assertRaises(ValueError):p.qualified_terms(dict(cpu_millis=1))


class InitialOriginTests(unittest.TestCase):
    def fixture(self,folder):
        root=Path(folder)/'storage';shadow=Path(folder)/'old-shadow'
        name='crypto/okx/example/part.parquet'
        path=root/name;path.parent.mkdir(parents=True);path.write_bytes(b'generated-not-parquet')
        old=shadow/name;old.parent.mkdir(parents=True);os.link(path,old)
        pin=hashlib.sha256(path.read_bytes()).hexdigest();length=path.stat().st_size
        inventory=Path(folder)/'inventory.sqlite'
        with sqlite3.connect(inventory) as db:
            db.execute('CREATE TABLE files(public TEXT PRIMARY KEY,origin TEXT,relative TEXT,sha TEXT,bytes INTEGER,role TEXT)')
            db.execute('INSERT INTO files VALUES(?,?,?,?,?,?)',(name,'canonical',name,pin,length,'payload'))
        digest=hashlib.sha256(json.dumps([name,pin,length,'payload'],separators=(',',':')).encode()+b'\n').hexdigest()
        payload=dict(status='F4_WHOLE_OLD_SHADOW_COST_NOT_COMMISSIONING',inventory_files=1,
            staged=dict(files=1,referenced_bytes=length,inventory_sha256=digest))
        return root,shadow,path,old,inventory,payload

    def test_only_authenticated_rows_are_statted_without_payload_reads_or_new_inode_exemption(self):
        with tempfile.TemporaryDirectory() as folder:
            root,shadow,path,old,inventory,payload=self.fixture(folder);charged=[]
            rows=p._inventory_origins(root,inventory,shadow,payload,guard=lambda:None,
                charge=lambda *v:charged.append(v))
            self.assertEqual(rows[0][1:3],[path.stat().st_dev,path.stat().st_ino])
            self.assertEqual(charged,[('read_bytes',inventory.stat().st_size)])
            body=dict(schema='HMD_F4_INITIAL_CANONICAL_INODE_ORIGIN_V1',manifest_sha256='a'*64,
                metadata_sha256={},nodes=rows,payload_bytes_read=0,unrelated_store_scanned=False)
            new=root/'crypto/okx/new.parquet';new.write_bytes(b'new candidate stays allocated')
            self.assertEqual(p.origin_inodes(body,root,'a'*64,guard=lambda:None),
                {(path.stat().st_dev,path.stat().st_ino)})
            old.unlink();old.write_bytes(path.read_bytes())
            with self.assertRaises(ValueError):p._inventory_origins(root,inventory,shadow,payload,
                guard=lambda:None,charge=lambda *v:None)

    def test_row_digest_origin_scope_and_payload_size_cannot_be_relabelled(self):
        for key,value in (('origin','private'),('relative','other'),('sha','b'*64),('bytes',999)):
            with self.subTest(key=key),tempfile.TemporaryDirectory() as folder:
                root,shadow,path,old,inventory,payload=self.fixture(folder)
                with sqlite3.connect(inventory) as db:db.execute('UPDATE files SET '+key+'=?',(value,))
                with self.assertRaises(ValueError):p._inventory_origins(root,inventory,shadow,payload,
                    guard=lambda:None,charge=lambda *v:None)


if __name__=='__main__':unittest.main()
