import unittest
from collectors.okx.numeric_archive import ArchiveError
from collectors.okx.profile_audit import HypothesisAudit


class ProfileAuditTests(unittest.TestCase):
    def test_real_audit_primitives_never_return_a_qualified_profile(self):
        audit=HypothesisAudit()
        audit.accept((0,0,'X',0,1,[(100,3,1)],[(110,5,2)]),0,0)
        audit.accept((0,1,'X',1,2,[(100,7,2)],[]),0,1)
        audit.accept((0,2,'X',1,3,[],[(110,0,0)]),0,2)
        audit.accept((0,3,'X',0,4,[(100,7,2)],[]),0,3)
        result=audit.report()
        self.assertFalse(result['replay_qualified']);self.assertFalse(result['consumer_released'])
        self.assertEqual(result['metrics']['absolute_delete_zero_prior_equal_snapshot'],1)
        self.assertEqual(result['metrics']['absolute_ignore_zero_prior_equal_snapshot'],0)
        self.assertEqual(result['metrics']['additive_delete_zero_prior_equal_snapshot'],0)
        self.assertEqual(result['witnesses']['replace_changed_existing']['before'],(3,1))
        self.assertEqual(result['witnesses']['delete_existing']['candidate_after'],None)
        self.assertFalse(result['snapshot_comparison_is_checksum'])

    def test_update_before_snapshot_rejected_and_empty_update_retains_candidate(self):
        audit=HypothesisAudit()
        with self.assertRaisesRegex(ArchiveError,'bootstrap'):
            audit.accept((0,0,'X',1,1,[],[]),0,0)
        audit.accept((0,0,'X',0,1,[(100,1,1)],[(110,2,1)]),0,0)
        audit.accept((0,1,'X',1,2,[],[]),0,1)
        self.assertEqual(audit.states['absolute_delete_zero'],[{100:(1,1)},{110:(2,1)}])
        self.assertEqual(audit.metrics['empty_updates'],1)
