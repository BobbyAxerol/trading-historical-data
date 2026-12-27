import os
import unittest
from unittest.mock import patch

from tools.okx_overnight import f4r_context as c,f4rm_authority as rm
from tools.okx_overnight import f4_production18_protocol as protocol


class Context(unittest.TestCase):
    def test_rm_is_explicit_not_latest_or_renewed_clock(self):
        with patch.dict(os.environ,{c.KEY:c.RM_NAME}):
            value=c.context()
            self.assertEqual(value['root'],c.CONTROL/'f4rm-20261119-v1')
            self.assertEqual(value['native_pair'],('native-12-2g','native-13-1g'))
            self.assertEqual(value['stage'],c.CONTROL/'f4-stage-2')
            self.assertEqual(value['token'],rm.TOKEN);self.assertEqual(value['worker_token'],rm.WORKER_TOKEN)
            self.assertEqual(value['deadline'],1795143600)
            self.assertIn(c.RM_NAME,c.prefix());compile(c.prefix()+'x=1','<prefix>','exec')

    def test_frozen_system310_context_precedes_import(self):
        source=protocol.system_metadata_bootstrap('/tmp/generated.zip','a'*64,context_name=c.RM_NAME)
        compile(source,'<metadata>','exec')
        self.assertLess(source.index(c.RM_NAME),source.index('importlib.import_module'))
        self.assertNotIn('/srv/primus/src',source)

    def test_no_attempt14_or_unused9_transfer(self):
        from tools.okx_overnight import f4_production18_native as n
        with patch.object(n,'CONTEXT',dict(name=c.RM_NAME)),patch.object(n,'ROOT',c.CONTROL/'generated'):
            self.assertEqual(n.folder_for(12,2).name,'native-12-2g')
            self.assertEqual(n.folder_for(13,1).name,'native-13-1g')
            for attempt,memory in ((14,1),(9,1),(12,1),(13,2)):
                with self.subTest(attempt=attempt,memory=memory),self.assertRaises(AssertionError):
                    n.folder_for(attempt,memory)


if __name__=='__main__':unittest.main()
