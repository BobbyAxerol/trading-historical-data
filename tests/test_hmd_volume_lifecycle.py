import copy
import importlib.util
import json
from pathlib import Path
import unittest
from unittest.mock import patch

SPEC=importlib.util.spec_from_file_location('lifecycle',Path(__file__).resolve().parents[1]/'tools/hmd_volume_lifecycle.py')
l=importlib.util.module_from_spec(SPEC);SPEC.loader.exec_module(l)


class LifecycleTests(unittest.TestCase):
    def fixture(self):
        config=dict(User='1000:1000',Env=['SENSITIVE_FIXTURE_ONLY'])
        host=dict(RestartPolicy=dict(Name='no',MaximumRetryCount=0))
        info=dict(Id='same-container',Image='same-image',Name='/exact',Config=config,HostConfig=host)
        entry=dict(id=info['Id'],image=info['Image'],config_sha256=l.digest(config),
                   original_host_sha256='previous',guarded_host_sha256=l.digest(host))
        return info,entry
    def test_missing_mount_prevents_every_docker_call(self):
        with patch.object(l,'active',side_effect=RuntimeError('missing mount')),patch.object(l,'docker') as docker:
            with self.assertRaises(RuntimeError):l.start_all({})
            docker.assert_not_called()
    def test_identity_and_configuration_drift_fail_closed(self):
        info,entry=self.fixture();l.validate(info,entry)
        for key in ('Id','Image'):
            changed=dict(info,**{key:'different'})
            with self.assertRaises(RuntimeError):l.validate(changed,entry)
        bad=copy.deepcopy(info);bad['Config']['Env']=['changed']
        with self.assertRaises(RuntimeError):l.validate(bad,entry)
    def test_original_restart_allowed_only_for_stop_transition(self):
        info,entry=self.fixture();entry['guarded_host_sha256']='future';entry['original_host_sha256']=l.digest(info['HostConfig'])
        with self.assertRaises(RuntimeError):l.validate(info,entry)
        l.validate(info,entry,True)
    def test_reboot_empty_dns_arrays_reconstruct_exact_original_pin(self):
        info,entry=self.fixture()
        original=dict(info['HostConfig'],Dns=None,DnsOptions=None,DnsSearch=None,ExtraHosts=[])
        entry['guarded_host_sha256']=l.digest(original)
        current=dict(original,Dns=[],DnsOptions=[],DnsSearch=[])
        info['HostConfig']=current
        before=copy.deepcopy(info);prior=copy.deepcopy(entry)
        l.validate(info,entry)
        self.assertEqual(info,before);self.assertEqual(entry,prior)
    def test_real_resource_security_mount_and_dns_changes_still_rejected(self):
        info,entry=self.fixture()
        original=dict(info['HostConfig'],Dns=None,DnsOptions=None,DnsSearch=None,
                      Memory=512,CapDrop=['ALL'],Binds=['/canonical:/data:ro'])
        entry['guarded_host_sha256']=l.digest(original)
        for change in ({'Memory':1024},{'CapDrop':[]},{'Binds':['/other:/data:rw']},
                       {'Dns':['8.8.8.8']},{'DnsSearch':['example.test']},
                       {'DnsOptions':['timeout:1']},{'NewField':None}):
            bad=dict(info,HostConfig=dict(original,Dns=[],DnsOptions=[],DnsSearch=[]))
            bad['HostConfig'].update(change)
            with self.assertRaises(RuntimeError):l.validate(bad,entry)
    def test_dns_normalization_never_changes_restart_authority(self):
        info,entry=self.fixture()
        original=dict(info['HostConfig'],Dns=None,DnsOptions=None,DnsSearch=None)
        entry['original_host_sha256']=l.digest(original);entry['guarded_host_sha256']='different'
        info['HostConfig']=dict(original,Dns=[],DnsOptions=[],DnsSearch=[])
        with self.assertRaises(RuntimeError):l.validate(info,entry)
        l.validate(info,entry,True)
    def test_exact_allowlist_no_generic_target(self):
        self.assertEqual(len(l.NAMES),15)
        self.assertTrue(all(n.startswith('primus-historical-market-data-') for n in l.NAMES))
        self.assertFalse(any('deribit' in n for n in l.NAMES))
    def test_stop_signal_never_has_force_kill_timeout(self):
        source=Path(l.__file__).read_text()
        self.assertIn("'--signal','SIGINT','--timeout','-1'",source)
        self.assertNotIn("'--force'",source)

    def vn_entry(self):
        return dict(id=l.VN_M1_ID,image=l.VN_M1_IMAGE,patches=dict(l.VN_M1_ORIGINAL))

    def test_original_patch_still_passes_without_successor_helper(self):
        entry=self.vn_entry();before=copy.deepcopy(entry)
        with patch.object(l,'docker',return_value=json.dumps(l.VN_M1_ORIGINAL)) as docker:
            l.verify_patch(l.VN_M1_NAME,entry)
            self.assertEqual(docker.call_count,1)
        self.assertEqual(entry,before)

    def test_exact_approved_vn_m1_patch_checks_helper_without_registry_repin(self):
        entry=self.vn_entry();before=copy.deepcopy(entry)
        first={key:l.VN_M1_PATCH[key] for key in l.VN_M1_ORIGINAL}
        with patch.object(l,'docker',side_effect=[json.dumps(first),json.dumps(l.VN_M1_PATCH)]) as docker:
            l.verify_patch(l.VN_M1_NAME,entry)
            self.assertEqual(docker.call_count,2)
            self.assertIn('collectors/vn_maintenance_recovery.py',docker.call_args.args[-1])
        self.assertEqual(entry,before)

    def test_successor_never_accepts_other_identity_lineage_or_module(self):
        first={key:l.VN_M1_PATCH[key] for key in l.VN_M1_ORIGINAL}
        for change in ({'id':'different'},{'image':'different'},
                {'patches':dict(l.VN_M1_ORIGINAL,extra='unknown')}):
            with self.subTest(change=change),patch.object(l,'docker',return_value=json.dumps(first)):
                with self.assertRaises(RuntimeError):l.verify_patch(l.VN_M1_NAME,dict(self.vn_entry(),**change))
        with patch.object(l,'docker',return_value=json.dumps(first)):
            with self.assertRaises(RuntimeError):l.verify_patch('other-container',self.vn_entry())
        for key in l.VN_M1_PATCH:
            wrong=dict(l.VN_M1_PATCH);wrong[key]='f'*64
            with self.subTest(key=key),patch.object(l,'docker',side_effect=[json.dumps(first),json.dumps(wrong)]):
                with self.assertRaises(RuntimeError):l.verify_patch(l.VN_M1_NAME,self.vn_entry())


if __name__=='__main__':unittest.main()
