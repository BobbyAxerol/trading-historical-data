"""Tiny stdlib negative fixtures; synthetic facts are NOT actual isolation proof."""
import unittest

from tools.okx_overnight import night_n2 as n
from tools.okx_overnight.n204_offline_profile import validate


class OfflineProfileTests(unittest.TestCase):
    def fixture(self):
        command=['-I','-B','-c','frozen fixture bootstrap']
        document=dict(Id='a'*64,
            Image='sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45',
            RestartCount=0,HostConfig=dict(NanoCpus=1000000000,Memory=2*n.GIB,
                MemorySwap=2*n.GIB,PidsLimit=128,ReadonlyRootfs=True,CapDrop=['ALL'],
                CapAdd=None,SecurityOpt=['no-new-privileges'],Privileged=False,
                NetworkMode='none',CgroupParent='primus-build.slice',PidMode='',
                IpcMode='private',RestartPolicy=dict(Name='no')),
            Config=dict(User='1000:1000',Entrypoint=['python'],Cmd=command))
        inside=dict(uid=1000,euid=1000,netns='net:[200]',interfaces=['lo'],
            root_readonly=True,no_new_privileges='1',
            capabilities_effective='0000000000000000',
            capabilities_permitted='0000000000000000',capabilities_bounding='0000000000000000')
        return document,inside,dict(container_id='a'*64,command=command,host_netns='net:[100]')

    def test_pass_is_fixture_only_not_live_data_or_commissioning(self):
        doc,inside,expected=self.fixture();result=validate(doc,inside,**expected)
        self.assertFalse(result['live_canary_qualified'])
        self.assertFalse(result['data_accepted']);self.assertFalse(result['commissioning_approved'])

    def test_native_scope_or_mocked_socket_cannot_replace_container_document(self):
        _,inside,expected=self.fixture()
        with self.assertRaises(n.N2Error):validate(dict(scope='primus-build-test.scope'),inside,**expected)

    def test_measurement_profile_requires_explicit_actual_2cpu_4gib_not_rewritten_inspect(self):
        doc,inside,expected=self.fixture()
        with self.assertRaises(n.N2Error):validate(doc,inside,**expected,resource_profile=(2,4*n.GIB))
        doc['HostConfig'].update(NanoCpus=2000000000,Memory=4*n.GIB,MemorySwap=4*n.GIB)
        self.assertFalse(validate(doc,inside,**expected,resource_profile=(2,4*n.GIB))['data_accepted'])
        with self.assertRaises(n.N2Error):validate(doc,inside,**expected)
        with self.assertRaises(n.N2Error):validate(doc,inside,**expected,resource_profile=(4,8*n.GIB))

    def test_every_missing_security_resource_or_network_setting_refuses(self):
        bad=dict(NanoCpus=2000000000,Memory=n.GIB,MemorySwap=4*n.GIB,
            PidsLimit=256,ReadonlyRootfs=False,CapDrop=[],CapAdd=['NET_ADMIN'],
            SecurityOpt=[],Privileged=True,NetworkMode='host',CgroupParent='',
            PidMode='host',IpcMode='host',RestartPolicy=dict(Name='always'))
        for key,value in bad.items():
            doc,inside,expected=self.fixture();doc['HostConfig'][key]=value
            with self.subTest(key=key),self.assertRaises(n.N2Error):validate(doc,inside,**expected)

    def test_wrong_container_image_user_or_frozen_command_refuses(self):
        for key,value in (('Id','b'*64),('Image','native-python'),('RestartCount',1)):
            doc,inside,expected=self.fixture();doc[key]=value
            with self.subTest(key=key),self.assertRaises(n.N2Error):validate(doc,inside,**expected)
        for key,value in (('User','0:0'),('Entrypoint',['sh']),('Cmd',['unfrozen'])):
            doc,inside,expected=self.fixture();doc['Config'][key]=value
            with self.subTest(key=key),self.assertRaises(n.N2Error):validate(doc,inside,**expected)

    def test_real_kernel_facts_must_match_readonly_no_caps_no_new_privs_and_own_netns(self):
        bad=dict(uid=0,euid=0,netns='net:[100]',interfaces=['lo','eth0'],
            root_readonly=False,no_new_privileges='0',
            capabilities_effective='0000000000000001',
            capabilities_permitted='0000000000000001',capabilities_bounding='0000000000000001')
        for key,value in bad.items():
            doc,inside,expected=self.fixture();inside[key]=value
            with self.subTest(key=key),self.assertRaises(n.N2Error):validate(doc,inside,**expected)


if __name__=='__main__':unittest.main()
