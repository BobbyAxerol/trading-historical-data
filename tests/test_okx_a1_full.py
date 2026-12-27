"""Finite full-A1 contract fixtures; no runtime/data/launcher authorization."""
from copy import deepcopy
import os
from pathlib import Path
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import a1_full as f,a1_meter as m,authority as old
from tools.okx_overnight import a1_full_control as c


class FullA1Tests(unittest.TestCase):
    def activation(self):
        return dict(packet=f.PACKET_ID,owner_reply=f.OWNER_REPLY,proposal_sha256=f.PROPOSAL_SHA,
            started_epoch=f.STARTED,deadline_epoch=f.DEADLINE,caps=dict(f.A1_CAPS),
            manifest_sha256=f.MANIFEST,clock_domain=f.n.BOOT,max_starts=2,
            prior_budgets_reset=False,network_requests=0,raw_deleted=0,consumer_released=False)

    def test_new_exact_authority_never_changes_old_defaults(self):
        self.assertEqual(f.DEADLINE-f.STARTED,36*3600)
        self.assertEqual(old.CAPS['N02']['cpu_seconds'],15000)
        self.assertEqual(old.CAPS['N02']['temp_bytes'],64*f.GIB)
        self.assertEqual(f.A1_CAPS['cpu_seconds'],110000)
        self.assertEqual(f.A1_CAPS['temp_bytes'],128*f.GIB)
        self.assertEqual(f.A1_CAPS['read_bytes'],old.CAPS['N02']['read_bytes'])
        self.assertEqual(f.A1_CAPS['output_bytes'],old.CAPS['N02']['output_bytes'])
        f.validate_activation(self.activation(),now=f.STARTED+1)

    def test_no_clock_or_scope_or_owner_or_endpoint_mutation(self):
        for changed in (dict(deadline_epoch=f.DEADLINE+1),dict(max_starts=3),dict(network_requests=1),
                dict(raw_deleted=1),dict(consumer_released=True),dict(prior_budgets_reset=True),
                dict(manifest_sha256='0'*64),dict(owner_reply='approved'),dict(caps=old.CAPS['N02'])):
            value=self.activation();value.update(changed)
            with self.subTest(changed=changed),self.assertRaises(QualificationError):
                f.validate_activation(value,now=f.STARTED+1)
        for now in (f.STARTED-1,f.DEADLINE-60,float('nan')):
            with self.assertRaises(QualificationError):f.validate_activation(self.activation(),now=now)

    def registration(self):
        activation=self.activation();ready=dict(files=248)
        phase=dict(packet=f.PACKET_ID,phase_started_epoch=f.STARTED,deadline_epoch=f.DEADLINE,
            predecessor_readiness_sha256=f.digest(ready))
        reg=dict(packet=f.PACKET_ID,phase='N02',caps=f.A1_CAPS,attempt='a1',prior_attempts=[],
            phase_started_epoch=f.STARTED,deadline_epoch=f.DEADLINE,readiness=ready,
            activation_sha256=f.digest(activation),phase_activation_sha256=f.digest(phase),
            manifest_sha256=f.MANIFEST,clock_domain=f.n.BOOT,
            cpu_seconds_debit=3400,read_bytes_debit=f.PRIOR_READ+f.PREP_READ+f.CONTROLLER_READ,
            retained_temp_bytes_debit=1,metadata_output_bytes_debit=138317824,
            regression=dict(passed=True,skipped=0))
        return reg,phase,activation,ready

    def test_one_full_start_requires_actual_fixture_and_no_debit_reset(self):
        reg,phase,activation,ready=self.registration()
        f.validate_registration(reg,phase,activation,ready,now=f.STARTED+1)
        for changes in (dict(attempt='a2'),dict(prior_attempts=[{}]),dict(cpu_seconds_debit=100),
                dict(read_bytes_debit=0),dict(metadata_output_bytes_debit=0),
                dict(regression=dict(passed=False,skipped=0)),dict(regression=dict(passed=True,skipped=1))):
            with self.subTest(changes=changes),self.assertRaises(QualificationError):
                f.validate_registration(dict(reg,**changes),phase,activation,ready,now=f.STARTED+1)

    def facts(self):
        return dict(process_tree_cpu_seconds=16000,cgroup_cpu_seconds=17000,
            process_io=dict(rchar=100),temp_bytes=90*f.GIB,output_bytes=f.GIB)

    def test_new_meter_caps_explicit_old_meter_still_refuses(self):
        args=dict(now=f.STARTED+100,deadline_epoch=f.DEADLINE,hard_deadline=f.DEADLINE,
            cpu_debit=3400,read_debit=f.PRIOR_READ)
        result=m.fence(self.facts(),caps=f.A1_CAPS,**args)
        self.assertEqual(result['cpu_seconds_charged'],20400)
        self.assertEqual(result['read_bytes_charged'],f.PRIOR_READ+100)
        with self.assertRaises(QualificationError):m.fence(self.facts(),**args)
        for key,value in (('temp_bytes',128*f.GIB+1),('output_bytes',24*f.GIB),
                ('cgroup_cpu_seconds',110000)):
            changed=self.facts();changed[key]=value
            with self.assertRaises(QualificationError):m.fence(changed,caps=f.A1_CAPS,**args)
        with self.assertRaises(QualificationError):
            m.fence(self.facts(),caps=f.A1_CAPS,logical_reads=256*f.GIB,**args)

    def test_all_retained_namespaces_count_hardlinked_inode_only_once(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);a=root/'one';b=root/'two';a.mkdir();b.mkdir();(b/'_scratch').mkdir()
            (a/'part').write_bytes(b'payload');os.link(a/'part',b/'same-inode')
            (b/'_scratch/spill').write_bytes(b'temp')
            actual=m.allocation_many([a,b])
            self.assertEqual(actual['files'],2);self.assertEqual(actual['logical_bytes'],11)
            self.assertGreater(actual['temp_bytes'],0);self.assertGreater(actual['output_bytes'],0)

    def retained(self):
        artifact=dict(relative='complete/a',report_sha256='a'*64)
        bound=dict(groups={str(i):dict(rows=i+1) for i in range(8)},measurement_parts=16,
            measurement_rows=28956,artifacts=[artifact])
        retained=dict(passed=True,selection_parts=16,selection_rows=28956,groups={str(i):{} for i in range(8)},
            fit=dict(multiplier=2,source_accepted=False,read_model='WHOLE_SHARD_BYTES_PLUS_SCALED_PIPELINE_RESIDUAL_V2'))
        pins={name:'a'*64 for name in f.SEMANTIC_FILES}
        return bound,retained,deepcopy(bound),pins

    def test_retained_real_r2_only_same_inputs_and_unchanged_semantics(self):
        bound,retained,inventory,pins=self.retained()
        result=f.qualify_retained_measurement(bound,retained,inventory,semantic_pins=pins,current_pins=pins)
        self.assertFalse(result['source_accepted']);self.assertEqual(retained['fit'],result)
        result['multiplier']=9;self.assertEqual(retained['fit']['multiplier'],2)
        for changed in (dict(bound,measurement_rows=1),dict(bound,groups={}),
                dict(bound,artifacts=[dict(relative='complete/b',report_sha256='a'*64)])):
            with self.assertRaises(QualificationError):
                f.qualify_retained_measurement(changed,retained,inventory,semantic_pins=pins,current_pins=pins)
        changed=dict(pins);changed[f.SEMANTIC_FILES[0]]='b'*64
        with self.assertRaises(QualificationError):
            f.qualify_retained_measurement(bound,retained,inventory,semantic_pins=pins,current_pins=changed)

    def test_exact_offline_argv_and_readonly_payloads_no_other_modes(self):
        for mode in ('fixture','full'):
            command=c.argv('a'*64,mode)
            self.assertEqual(command[command.index('--pull')+1],'never')
            self.assertEqual(command[command.index('--network')+1],'none')
            self.assertIn('--read-only',command);self.assertNotIn('--privileged',command)
            self.assertIn('inside('+repr(mode)+')',command[-1])
            for source,destination,writable in c.mounts(mode):
                if destination in ('/t1','/s1','/storage','/capture','/r2'):
                    self.assertFalse(writable)
        for mode in ('measurement','publish','retry','backfill'):
            with self.assertRaises(QualificationError):c.bootstrap('a'*64,mode)


if __name__=='__main__':unittest.main()
