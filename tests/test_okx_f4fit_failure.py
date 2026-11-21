"""Tiny terminal-closeout fixtures only; not native/market qualification."""
from copy import deepcopy
import unittest
from tools.okx_overnight import f4fit_failure as failure


class FailureCloseout(unittest.TestCase):
    def facts(self):
        return dict(Id=failure.CID,State=dict(Status='exited',ExitCode=1,Pid=0,
            Running=False,OOMKilled=False),RestartCount=0,HostConfig=dict(
            RestartPolicy=dict(Name='no'),NanoCpus=1000000000,
            Memory=2*failure.finite.GIB,MemorySwap=2*failure.finite.GIB))

    def test_actual_terminal_profile_is_required(self):
        self.assertEqual(failure.terminal(self.facts())['container_id'],failure.CID)
        for path,value in ((('Id',),'0'*64),(('State','Status'),'running'),
                (('State','ExitCode'),0),(('State','Pid'),1),(('State','Running'),True),
                (('State','OOMKilled'),True),(('RestartCount',),1),
                (('HostConfig','RestartPolicy','Name'),'always'),
                (('HostConfig','NanoCpus'),2000000000),
                (('HostConfig','Memory'),failure.finite.GIB),
                (('HostConfig','MemorySwap'),3*failure.finite.GIB)):
            with self.subTest(path=path):
                wrong=deepcopy(self.facts());target=wrong
                for key in path[:-1]:target=target[key]
                target[path[-1]]=value
                with self.assertRaises(AssertionError):failure.terminal(wrong)

    def receipts(self):
        return (dict(finite_token=failure.a.WORKER_TOKEN,source_zip_sha256=failure.SOURCE,
            container_name='primus-hmd-okx-f4-fit-final-stage8-canary',
            manifest_sha256=failure.a.MANIFEST),dict(container_id=failure.CID),
            dict(container_id=failure.CID,registration_sha256='a'*64,
                source_zip_sha256=failure.SOURCE,commissioned=False))

    def test_registration_precedes_container_creation(self):
        reg,container,progress=self.receipts()
        self.assertNotIn('container_id',reg)
        failure.links(reg,container,progress,'a'*64)

    def test_every_cross_receipt_identity_is_required(self):
        for index,key,value in ((0,'finite_token','0'*64),(0,'source_zip_sha256','0'*64),
                (0,'container_name','other'),(0,'manifest_sha256','0'*64),
                (1,'container_id','0'*64),(2,'container_id','0'*64),
                (2,'registration_sha256','0'*64),(2,'source_zip_sha256','0'*64),
                (2,'commissioned',True)):
            with self.subTest(index=index,key=key):
                items=self.receipts();items[index][key]=value
                with self.assertRaises(AssertionError):failure.links(*items,'a'*64)


if __name__=='__main__':unittest.main()
