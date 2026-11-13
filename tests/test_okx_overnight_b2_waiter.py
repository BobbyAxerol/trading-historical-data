"""Pure finite coordinator command fixtures; no Docker or runtime writes."""
import os
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import n02_b2_waiter as w


class B2WaiterTests(unittest.TestCase):
    def test_each_entry_is_digest_verified_frozen_and_exact(self):
        for stage,module,arg in (
            ('observer',w.MODULE,'--observe-approved'),('admission',w.MODULE,'--inside-normal-slot'),
            ('activation','tools.okx_overnight.n02_control','--activate-approved'),
            ('controller','tools.okx_overnight.n02_control','--run-approved')):
            command=w.frozen_command('a'*64,module,arg,stage)
            self.assertEqual(command[:4],['/usr/bin/python3','-I','-B','-c'])
            compile(command[-1],'<frozen coordinator>','exec')
            self.assertIn("SOURCE_SHA='"+'a'*64+"'",command[-1])
            self.assertIn('hashlib.sha256(p.read_bytes()).hexdigest()==SOURCE_SHA',command[-1])
            self.assertIn('sys.argv=['+repr(module)+','+repr(arg)+']',command[-1])
            self.assertIn(w.PREFIX+'-'+stage+'-source',command[-1])
            self.assertIn(str(w.SOURCE),command[-1])

    def test_wrong_digest_module_argument_or_stage_never_creates_command(self):
        for digest,module,arg,stage in (
            ('bad',w.MODULE,'--observe-approved','observer'),
            ('z'*64,w.MODULE,'--observe-approved','observer'),
            ('a'*64,'tools.other','--observe-approved','observer'),
            ('a'*64,w.MODULE,'--install-approved','observer'),
            ('a'*64,w.MODULE,'--observe-approved','new-retry')):
            with self.subTest(stage=stage),self.assertRaises(QualificationError):
                w.frozen_command(digest,module,arg,stage)

    def test_forward_uses_normal_slot_as_bobby_without_sudo_or_busy_bypass(self):
        command=w.normal_command('b'*64)
        self.assertEqual(command[:2],['/usr/local/bin/primus-build','--'])
        self.assertEqual(command[2:6],['/usr/bin/python3','-I','-B','-c'])
        self.assertNotIn('sudo',command);self.assertNotIn('--wait',command)
        self.assertIn('--inside-normal-slot',command[-1])

    def test_metadata_unit_caps_and_global_clock_not_renewed(self):
        now=w.a.DEADLINE-1000
        command=w.unit_command('c'*64,now)
        for value in ('Slice=primus-build.slice','CPUQuota=25%','MemoryMax=512M',
            'MemorySwapMax=0','TasksMax=128','Restart=no','RuntimeMaxSec=1000'):
            self.assertIn(value,command)
        self.assertIn(w.APPROVAL+'=approved',command)
        self.assertIn('bobby',command);self.assertNotIn('--collect',command)
        for now in (w.a.DEADLINE-360,w.a.DEADLINE,w.a.DEADLINE+1):
            with self.assertRaisesRegex(QualificationError,'HARD_DEADLINE'):w.unit_command('c'*64,now)

    def test_old_packet_flag_alone_is_not_new_coordinator_approval(self):
        with patch.dict(os.environ,{'PRIMUS_HMD_N_20261113_APPROVED':'approved'},clear=True), \
                patch.object(w.subprocess,'run') as command:
            with self.assertRaisesRegex(QualificationError,'OWNER_APPROVAL'):w.install()
            command.assert_not_called()


if __name__=='__main__':unittest.main()
