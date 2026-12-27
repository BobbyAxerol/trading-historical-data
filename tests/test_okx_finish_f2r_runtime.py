"""Generated runtime namespace/envelope checks; not actual kernel evidence."""
import hashlib
import unittest
from unittest.mock import patch
from tools.okx_overnight import f_finish_f2r_runtime as r,f_finish_f2_runtime as old
from tools.okx_overnight import f_finish_f2r_budget as b


class RecoveryRuntimeTests(unittest.TestCase):
    def envelope(self):
        return dict(f2r_authority_sha256=hashlib.sha256(b'authority').hexdigest(),f2r_first_prep_epoch=b.FIRST,
            f2r_deadline_epoch=b.DEADLINE,f2r_controller_cpu_reserve=2500,starts_consumed=2,
            worker_deadline_epoch=b.DEADLINE-3600,publication_deadline_epoch=b.DEADLINE,
            f2r_original_failure_reclassified=False)

    def test_new_namespace_and_bootstrap_never_old_generation(self):
        self.assertNotEqual(r.RUN,old.RUN);self.assertNotEqual(r.NAME,old.NAME)
        command=r.argv('a'*64,'b'*64)
        self.assertIn('f_finish_f2r_stage',command[-1]);self.assertIn(str(r.RUN/'out'),str(command))
        self.assertNotIn(str(old.RUN/'out'),str(command))
        self.assertEqual({target for _,target,_ in r.bindings()},{target for _,target,_ in old.bindings()})

    def test_new_authority_is_explicit_and_old_failure_immutable(self):
        with patch.object(r.a,'read',return_value=b'authority'):
            self.assertEqual(r.recovery_envelope(self.envelope()),self.envelope())
            for changed in (dict(starts_consumed=1),dict(f2r_controller_cpu_reserve=600),
                dict(f2r_original_failure_reclassified=True),dict(publication_deadline_epoch=b.DEADLINE+1),
                dict(f2r_authority_sha256='0'*64)):
                with self.subTest(changed=changed),self.assertRaises(Exception):
                    r.recovery_envelope(dict(self.envelope(),**changed))


if __name__=='__main__':unittest.main()
