"""Synthetic C authority/terminal/query regression. Never a real data PASS."""
import copy
import datetime as dt
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import packet_c as c,packet_c_contract as contract,a1_meter
from tools.okx_overnight.packet_c_v04 import reference
from tools.run_okx_nonbook_t1_20261112 import IMAGE


class PacketCTests(unittest.TestCase):
    def activation(self):
        return c.activation(1794590000.,boot=c.BOOT,identity=c.IDENTITY_SHA,device=2048)

    def readiness(self):
        attestation=dict(status='C_F0_METADATA_CLOSEOUT_NOT_PAYLOAD_ACCEPTANCE',original_exit_code=1,
            checkpoint_sha256=c.CHECKPOINT,original_failure_sha256=c.FAILURE,
            files=[dict(rows=1,parts=1) for _ in range(248)])
        observed=dict(status='C_ACTUAL_CLEAN_EXIT_REQUIRES_REPORT',actual_exit_code=0,
            oom=False,restarts=0,finished_epoch=1794590020.)
        return attestation,observed,c.readiness(attestation,observed)

    def test_new_window_does_not_renew_original_authority_or_remove_failure(self):
        activation=self.activation();self.assertEqual(activation['hard_deadline'],1794618000)
        self.assertEqual(activation['max_starts_per_stage'],1)
        self.assertFalse(activation['old_budgets_reset']);self.assertFalse(activation['consumer_released'])
        c.validate_activation(activation,now=1794590100.)
        for key,value in [('hard_deadline',c.DEADLINE+1),('max_starts_per_stage',2),
                          ('manifest_sha256','a'*64),('clock_domain','another-boot')]:
            doc=copy.deepcopy(activation);doc[key]=value
            with self.assertRaises(QualificationError):c.validate_activation(doc,now=1794590100.)
        with self.assertRaises(QualificationError):c.validate_activation(activation,now=c.DEADLINE-59)

    def test_late_or_different_volume_admission_is_not_a_new_grant(self):
        for now,boot,identity in [(c.LATEST_A1,c.BOOT,c.IDENTITY_SHA),
            (1794590000.,'other',c.IDENTITY_SHA),(1794590000.,c.BOOT,'a'*64)]:
            with self.assertRaises(QualificationError):c.activation(now,boot=boot,identity=identity,device=2048)

    def test_f0_is_separate_actual_exit_zero_not_forged_old_exit_zero(self):
        attestation,observed,ready=self.readiness()
        self.assertEqual(ready['rows'],248);self.assertFalse(ready['consumer_released'])
        self.assertEqual(ready['observed']['status'],'C_F0_CLEAN_CLOSEOUT_NOT_ORIGINAL_CAPTURE_EXIT0')
        self.assertEqual(attestation['original_exit_code'],1)
        for key,value in [('actual_exit_code',1),('oom',True),('restarts',1)]:
            bad=dict(observed);bad[key]=value
            with self.assertRaises(QualificationError):c.readiness(attestation,bad)
        attestation['original_exit_code']=0
        with self.assertRaises(QualificationError):c.readiness(attestation,observed)

    def test_f0_encoded_hash_matches_immutable_file_not_pretty_json(self):
        attestation,_,ready=self.readiness()
        with tempfile.TemporaryDirectory() as folder:
            path=Path(folder)/'f0-result.json';c.old.exclusive_json(path,attestation)
            self.assertEqual(hashlib.sha256(path.read_bytes()).hexdigest(),ready['result_sha256'])
            self.assertEqual(c.bounded(path,ready['result_sha256']),attestation)

    def registration(self):
        activation=self.activation();_,_,ready=self.readiness();now=1794590030.
        phase=dict(packet='C',phase_started_epoch=now,budget_started_epoch=1794590010.,deadline_epoch=1794600810.,
            predecessor_readiness_sha256=c.digest(ready))
        reg=dict(packet='C',attempt='a1',prior_attempts=[],phase='N02',caps=c.old.CAPS['N02'],
            activation_sha256=c.digest(activation),phase_activation_sha256=c.digest(phase),
            phase_started_epoch=now,budget_started_epoch=phase['budget_started_epoch'],
            deadline_epoch=phase['deadline_epoch'],readiness=ready,manifest_sha256=c.MANIFEST,
            cpu_seconds_debit=430,read_bytes_debit=1024*c.MIB+55106497,metadata_output_bytes_debit=128*c.MIB)
        return reg,phase,activation,ready

    def test_a1_all_prior_debits_and_new_finite_clock_required(self):
        args=self.registration();c.validate_registration(*args,now=1794590040.)
        for key,value in [('attempt','a2'),('cpu_seconds_debit',429),('read_bytes_debit',0),
            ('metadata_output_bytes_debit',0),('deadline_epoch',c.DEADLINE+1),('prior_attempts',['old'])]:
            values=copy.deepcopy(args);values[0][key]=value
            with self.assertRaises(QualificationError):c.validate_registration(*values,now=1794590040.)

    def test_old_meter_default_remains_expired_explicit_c_context_is_separate(self):
        facts=dict(process_tree_cpu_seconds=1,cgroup_cpu_seconds=1,process_io=dict(rchar=1),temp_bytes=0,output_bytes=0)
        with self.assertRaises(QualificationError):
            a1_meter.fence(facts,now=1794590000.,deadline_epoch=c.DEADLINE)
        allowed=a1_meter.fence(facts,now=1794590000.,deadline_epoch=c.DEADLINE,hard_deadline=c.DEADLINE)
        self.assertTrue(allowed['forward_work_allowed']);self.assertFalse(allowed['acceptance_pass'])

    def terminal(self,stage):
        caps=c.CAPS['A1' if stage=='tests' else stage.upper()]
        reg=dict(stage=stage,source_zip_sha256='a'*64,phase_started_epoch=1794590100.,deadline_epoch=1794590400.)
        stamp=lambda t:dt.datetime.fromtimestamp(t,dt.timezone.utc).isoformat().replace('+00:00','Z')
        actual=dict(Id='synthetic',Image=IMAGE,RestartCount=0,
            HostConfig=dict(RestartPolicy=dict(Name='no'),NanoCpus=caps['cpus']*10**9,
                Memory=caps['memory'],MemorySwap=caps['memory'],PidsLimit=128,ReadonlyRootfs=True,
                CapDrop=['ALL'],SecurityOpt=['no-new-privileges'],NetworkMode='none',CgroupParent='primus-build.slice'),
            Config=dict(User='1000:1000',Entrypoint=['python'],Cmd=contract.bootstrap('a'*64,stage)),
            Mounts=[dict(Type='bind',Source=str(p),Destination=q,RW=not ro) for p,q,ro in contract.mounts(stage)],
            State=dict(Running=False,Status='exited',ExitCode=0,OOMKilled=False,Dead=False,Paused=False,
                Restarting=False,Error='',StartedAt=stamp(1794590110),FinishedAt=stamp(1794590130)))
        return actual,reg,dict(container_id='synthetic')

    def test_all_four_invocations_are_exact_offline_capped_no_build_or_payload_mutation(self):
        for stage in ('tests','f0','a1','v04'):
            args=contract.argv('a'*64,stage)
            self.assertEqual(args[args.index('--network')+1],'none')
            self.assertEqual(args[args.index('--pull')+1],'never')
            self.assertEqual(args[args.index('--restart')+1],'no')
            self.assertNotIn('--rm',args);compile(contract.bootstrap('a'*64,stage)[-1],'bootstrap','exec')
            actual,reg,launch=self.terminal(stage)
            self.assertFalse(contract.terminal(actual,reg,launch)['acceptance_pass'])
            if stage!='tests':
                mounts={q:ro for _,q,ro in contract.mounts(stage)}
                self.assertTrue(all(mounts[k] for k in ('/capture','/venue','/storage','/t1','/s1')))

    def test_wrong_mount_or_network_or_oom_or_nonzero_cannot_be_success(self):
        for section,key,value in [('HostConfig','NetworkMode','bridge'),('State','OOMKilled',True),
            ('State','ExitCode',1),('HostConfig','MemorySwap',8*c.GIB)]:
            actual,reg,launch=self.terminal('a1');actual[section][key]=value
            with self.assertRaises(QualificationError):contract.terminal(actual,reg,launch)
        actual,reg,launch=self.terminal('a1');actual['Mounts'][0]['RW']=False
        with self.assertRaises(QualificationError):contract.terminal(actual,reg,launch)

    def test_reference_preserves_quote_decimal_precision_beyond_default_context(self):
        rows=[dict(time=t*60000,open=Decimal('1.1'),high=Decimal('1.2'),low=Decimal('1.0'),
            close=Decimal('1.15'),volume=Decimal('12345.123456789012345678901234'),
            quote_volume=Decimal('24690.246913578024691357802468')) for t in range(5)]
        actual=reference(rows,5)
        self.assertEqual(actual[0]['volume'],Decimal('61725.617283945061728394506170'))
        self.assertEqual(actual[0]['quote_volume'],Decimal('123451.234567890123456789012340'))
        self.assertEqual(actual[0]['time'],0)


if __name__=='__main__':unittest.main()
