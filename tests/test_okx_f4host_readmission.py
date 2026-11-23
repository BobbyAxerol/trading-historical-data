"""Tiny generated host-only fixtures, NOT native or commissioning proof."""
from copy import deepcopy
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from tools.okx_overnight import f4host_readmission as h
from tools.okx_overnight import f4prep_closeout_action as old


class HostReadmissionTests(unittest.TestCase):
    def fixture(self):
        directory=tempfile.TemporaryDirectory();self.addCleanup(directory.cleanup)
        root=Path(directory.name);(root/h.CHILD).mkdir();return root

    def samples(self,now):return [dict(epoch=now-30+i*15,available_bytes=h.MEMORY) for i in range(3)]

    def test_plan_keeps_every_original_upper_and_two_holds(self):
        value=h.plan()
        for k,v in h.p.plan()['actions'].items():self.assertEqual(value['actions'][k],v)
        self.assertEqual(value['full_upper_total'],dict(cpu_millis=7940000,
            read_bytes=136834973696,output_bytes=3670016000))
        self.assertFalse(value['new_financial_hold']);self.assertFalse(value['old_costs_reset'])
        self.assertEqual(value['new_get_quota'],0)

    def test_only_original_frozen_argv(self):
        for name,argv in h.COMMANDS.items():self.assertEqual(argv,old.COMMANDS[name])
        self.assertNotIn('freeze102',h.COMMANDS)
        self.assertNotIn('shell',h.COMMANDS)

    def test_clock_refuses_boundary_backdating_and_expiry(self):
        h.clock(h.p.PREP_END-10441,initial=True)
        for now in (h.p.FIRST-1,h.p.PREP_END-10440,h.p.PREP_END):
            with self.assertRaises(Exception):h.clock(now,initial=True)

    def test_stable_requires_three_spaced_fresh_samples(self):
        now=h.p.PREP_END-10500;good=self.samples(now);h.stable(good,now)
        for bad in (good[:2],list(reversed(good)),deepcopy(good)):
            if len(bad)==3 and bad==good:bad[0]['available_bytes']-=1
            with self.assertRaises(Exception):h.stable(bad,now)
        with self.assertRaises(Exception):h.stable(good,now+31)
        with self.assertRaises(Exception):h.stable(good,now-1)

    def test_memory_recheck_precedes_post(self):
        root=self.fixture();now=h.p.PREP_END-10500
        with patch.object(h,'memory',return_value=h.MEMORY-1):
            with self.assertRaisesRegex(Exception,'IN_SLOT_MEMORY'):
                h.post(root,'native102',now=now,samples=self.samples(now))
        self.assertEqual(list((root/h.CHILD).iterdir()),[])

    def test_one_readmission_full_upper_no_retry(self):
        root=self.fixture();now=h.p.PREP_END-10500
        with patch.object(h,'memory',return_value=h.MEMORY):
            posted=h.post(root,'native102',now=now,samples=self.samples(now))
            self.assertEqual(posted['upper'],h.p.plan()['actions']['native102'])
            with self.assertRaisesRegex(Exception,'REUSED'):
                h.post(root,'native102',now=now,samples=self.samples(now))

    def test_successor_refuses_missing_result_and_failed_result(self):
        root=self.fixture();now=h.p.PREP_END-10500
        with self.assertRaises(Exception):h.post(root,'freeze103',now=now)
        child=root/h.CHILD
        (child/'action-native102-intent.json').write_text(json.dumps(dict(command=list(h.COMMANDS['native102']))))
        (child/'action-native102-result.json').write_text(json.dumps(dict(status='STOP_RETAINED_NO_RETRY')))
        with self.assertRaisesRegex(Exception,'PRIOR_ACTION'):
            h.post(root,'freeze103',now=now)

    def test_stop_or_wrong_argv_refuses_successor(self):
        root=self.fixture();child=root/h.CHILD;now=h.p.PREP_END-10500
        (child/'action-native102-intent.json').write_text(json.dumps(dict(command=['sh'])))
        (child/'action-native102-result.json').write_text(json.dumps(dict(status='PASS')))
        with self.assertRaisesRegex(Exception,'PRIOR_ACTION'):h.post(root,'freeze103',now=now)
        (child/'action-native102-intent.json').write_text(json.dumps(dict(command=list(h.COMMANDS['native102']))))
        (child/'STOP.json').write_text('{}')
        with self.assertRaisesRegex(Exception,'STOP'):h.post(root,'freeze103',now=now)

    def test_old_memory_stop_is_never_rewritten(self):
        root=self.fixture();now=h.p.PREP_END-10500;path=root/'action-native102-result.json'
        path.write_bytes(b'old immutable STOP');raw=path.read_bytes()
        with patch.object(h,'memory',return_value=h.MEMORY):
            h.post(root,'native102',now=now,samples=self.samples(now))
        self.assertEqual(path.read_bytes(),raw)

    def test_exact_retained_stop_and_container_collision(self):
        root=self.fixture();folder=root/'native-102-2g';folder.mkdir()
        (root/'action-native102-intent.json').write_text(json.dumps(dict(name='native102',command=list(h.COMMANDS['native102']))))
        (root/'action-native102-result.json').write_text(json.dumps(dict(status='STOP_RETAINED_NO_RETRY',error_type='QualificationError',exit_code=1)))
        (folder/'system310-preflight.json').write_text(json.dumps(dict(source_zip_sha256=h.ZIP,version=[3,10],imports=9,
            status='FROZEN_SYSTEM_METADATA_PASS_NOT_COMMISSIONING')))
        pins={name:h.sha((root/name).read_bytes()) for name in h.FAILURES}
        with patch.object(h.p,'failed_proof'),patch.object(h,'FAILURES',pins),patch.object(h,'call',return_value=b'collision'):
            with self.assertRaisesRegex(Exception,'EXISTING_102'):h.retained(root,before_native=True)
        (folder/'native-start-intent.json').write_text('{}')
        with patch.object(h.p,'failed_proof'),patch.object(h,'FAILURES',pins):
            with self.assertRaisesRegex(Exception,'NO_ACTUAL_102'):h.retained(root,before_native=True)

    def test_wrong_receipt_hash_refuses_before_docker(self):
        root=self.fixture()
        for name in h.FAILURES:(root/name).write_text('{}')
        with patch.object(h.p,'failed_proof'),patch.object(h,'call') as call:
            with self.assertRaisesRegex(Exception,'EXACT_MEMORY'):h.retained(root,before_native=True)
            call.assert_not_called()

    def test_unknown_command_refuses_without_write(self):
        root=self.fixture()
        with self.assertRaisesRegex(Exception,'FROZEN_ARGV'):h.post(root,'shell',now=h.p.PREP_END-10500)
        self.assertEqual(list((root/h.CHILD).iterdir()),[])

    def test_wrong_frozen_config_stops_before_git_or_docker(self):
        root=self.fixture();folder=root/'native-102-2g';folder.mkdir()
        (folder/'source.zip').write_bytes(b'not the frozen ZIP')
        (folder/'config.json').write_text('{}')
        with patch.object(h,'call') as call:
            with self.assertRaisesRegex(Exception,'FROZEN_IDENTITIES'):h.frozen(root,root)
            call.assert_not_called()

    def test_extra_hold_or_live_stop_stops_before_any_action(self):
        from tools.okx_overnight import f4commission_control as ctl
        root=self.fixture()
        with patch.object(h.os,'getuid',return_value=1000),patch.object(h.os,'geteuid',return_value=1000),\
                patch.dict(h.os.environ,{h.c.KEY:h.c.PRODUCER_NAME,
                    'PRIMUS_HMD_F4_HOST_READMISSION_APPROVED':'approved'}),\
                patch.object(h,'clock'),patch.object(h.c,'context',return_value={'stage':root/'absent'}),\
                patch.object(h,'frozen'),patch.object(h,'retained'),patch.object(h,'sha',return_value=h.p.MANIFEST),\
                patch.object(h,'read',return_value=b'{}'),patch.object(ctl,'original_db') as database,\
                patch.object(h.p,'pending',side_effect=ValueError('EXTRA_HOLD_OR_LIVE_STOP')):
            with self.assertRaisesRegex(ValueError,'EXTRA_HOLD_OR_LIVE_STOP'):h.gates(root,before_native=True)
        self.assertEqual(list((root/h.CHILD).iterdir()),[])
