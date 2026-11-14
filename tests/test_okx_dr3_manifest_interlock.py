"""Synthetic control evidence only: never a real audit or release certificate."""
from copy import deepcopy
import hashlib
import json
import subprocess
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import dr3_manifest_interlock as r
from tests import test_okx_v06_source_runtime as fixture

CID = fixture.CID


class ManifestInterlockTests(unittest.TestCase):
    def setUp(self):
        self.zip=b'generated source fixture, not runtime'
        self.reg=dict(packet='V06-SOURCE-AUDIT-R1-20261114',caps=r.audit.CAPS,
            manifest_sha256=r.audit.MANIFEST,source_zip_sha256=hashlib.sha256(self.zip).hexdigest(),
            max_starts=1,retries=0,registered_epoch=r.audit.PREP_STARTED+2.125,
            prior_queue=dict(registration_sha256=r.audit.OLD_REG_PIN,charged_resources=r.audit.PRIOR))
        self.raw=json.dumps(self.reg).encode()
        for name,value in [('ZIP',hashlib.sha256(self.zip).hexdigest()),
                ('REGISTRATION',hashlib.sha256(self.raw).hexdigest())]:
            patcher=patch.object(r,name,value);patcher.start();self.addCleanup(patcher.stop)
        self.unit=dict(Id=r.audit.UNIT,ActiveState='active',MainPID='12345')

    def decide(self,**kwargs):
        values=dict(unit=self.unit,ids=[]);values.update(kwargs)
        return r.decision(self.raw,self.zip,**values)

    def worker(self):
        worker=dict(self.reg,worker_started_epoch=r.audit.PREP_STARTED+120.125,
            worker_deadline_epoch=r.audit.PREP_STARTED+21720.1251)
        raw=json.dumps(worker).encode()
        actual=fixture.SourceRuntimeTests().actual()
        actual['Config']['Cmd']=r.audit.bootstrap(r.ZIP,hashlib.sha256(raw).hexdigest())
        return raw,actual

    def test_active_queue_blocks_without_inventing_container_or_start(self):
        value=self.decide()
        self.assertEqual(value['pending_manifest_stages'],[r.audit.UNIT])
        self.assertEqual(value['running_container_ids'],[])
        self.assertIsNone(value['audit_container_id'])
        for key in ('worker_started','runtime_changed','manifest_changed','data_accepted',
                'publication_authorized'):self.assertFalse(value[key])

    def test_actually_inactive_zero_worker_is_quiescent_not_accepted(self):
        value=self.decide(unit=dict(self.unit,ActiveState='inactive',MainPID='0'))
        self.assertEqual(value['pending_manifest_stages'],[])
        self.assertFalse(value['data_accepted']);self.assertFalse(value['publication_authorized'])

    def test_fractional_registered_worker_projection_and_live_actual_id(self):
        raw,actual=self.worker()
        value=self.decide(ids=[CID],worker_raw=raw,actual=actual,
            launch_raw=json.dumps(dict(container_id=CID)).encode())
        self.assertEqual(value['running_container_ids'],[CID])
        self.assertEqual(value['pending_manifest_stages'],[r.audit.UNIT])

    def test_controller_failure_does_not_mean_worker_terminal(self):
        raw,actual=self.worker()
        value=self.decide(unit=dict(self.unit,ActiveState='failed',MainPID='0'),
            ids=[CID],worker_raw=raw,actual=actual)
        self.assertEqual(value['running_container_ids'],[CID])
        self.assertFalse(r.quiescent(value))

    def test_actual_failed_terminal_can_be_quiescent_but_never_data_acceptance(self):
        raw,actual=self.worker();actual['State'].update(Running=False,Status='exited',
            Pid=0,ExitCode=137,OOMKilled=True)
        value=self.decide(unit=dict(self.unit,ActiveState='failed',MainPID='0'),
            ids=[CID],worker_raw=raw,actual=actual)
        self.assertTrue(r.quiescent(value));self.assertFalse(value['data_accepted'])

    def test_recorded_or_attempted_start_without_actual_handle_fails_closed(self):
        raw,_=self.worker()
        for kwargs in [dict(launch_raw=json.dumps(dict(container_id=CID)).encode()),
                dict(worker_raw=raw,unit=dict(self.unit,ActiveState='inactive',MainPID='0')),
                dict(ids=[CID]),dict(ids=['bad']),dict(ids=[CID,CID])]:
            with self.subTest(kwargs=kwargs),self.assertRaises(QualificationError):self.decide(**kwargs)

    def test_authentic_pin_identity_command_mount_and_lineage_drift_stop(self):
        with self.assertRaises(QualificationError):r.decision(self.raw+b' ',self.zip,self.unit,[])
        with self.assertRaises(QualificationError):r.decision(self.raw,self.zip+b'x',self.unit,[])
        raw,actual=self.worker()
        for change in (lambda a:a.update(Id='b'*64),lambda a:a.update(Name='/other'),
                lambda a:a.update(Image='sha256:'+'0'*64),
                lambda a:a['Config'].update(Cmd=['wrong']),
                lambda a:a['Mounts'][0].update(Source='/unrelated')):
            changed=deepcopy(actual);change(changed)
            with self.assertRaises(QualificationError):self.decide(ids=[CID],worker_raw=raw,actual=changed)
        wrong=json.loads(raw);wrong['registered_epoch']=str(wrong['registered_epoch'])
        with self.assertRaises(QualificationError):self.decide(ids=[CID],
            worker_raw=json.dumps(wrong).encode(),actual=actual)

    def test_invalid_unit_or_incomplete_terminal_is_never_a_terminal_inference(self):
        for unit in (dict(self.unit,Id='other.service'),dict(self.unit,ActiveState='unknown'),
                dict(self.unit,ActiveState='inactive',MainPID='12345')):
            with self.assertRaises(QualificationError):self.decide(unit=unit)
        raw,actual=self.worker();actual['State'].update(Running=False,Status='dead',Pid=0,ExitCode=1)
        with self.assertRaises(QualificationError):self.decide(ids=[CID],worker_raw=raw,actual=actual)

    def test_combine_preserves_known_live_ids_and_real_pending_stage(self):
        old=dict(running_container_ids=['b'*64],manifest_write_allowed=False)
        value=r.combine(old,self.decide())
        self.assertEqual(value['running_container_ids'],['b'*64])
        self.assertEqual(value['pending_manifest_stages'],[r.audit.UNIT])
        self.assertFalse(r.quiescent(value));self.assertFalse(value['manifest_write_allowed'])

    def test_observation_timeout_never_means_terminal_or_starts_a_worker(self):
        with patch.object(r.audit,'prior_queue'),patch.object(r,'_read') as read, \
                patch.object(r.subprocess,'check_output',side_effect=subprocess.TimeoutExpired('show',20)), \
                patch.object(r.subprocess,'run') as launch:
            with self.assertRaises(subprocess.TimeoutExpired):r.observe()
        self.assertFalse(launch.called);self.assertTrue(read.called)
