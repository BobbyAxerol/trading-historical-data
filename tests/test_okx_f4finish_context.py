"""Explicit FINISH selection, generated fixtures only."""
import os
import unittest
from unittest.mock import patch

from tools.okx_overnight import f4r_context as c,f4finish_authority as f
from tools.okx_overnight import f4_production18_protocol as p


class Context(unittest.TestCase):
    def test_same_unused_market_generation_both_exact_offline_pairs(self):
        for name,pair in ((c.FINISH_NAME,('native-14-2g','native-15-1g')),
                (c.FINISH_CORRECTED_NAME,('native-16-2g','native-17-1g'))):
            with patch.dict(os.environ,{c.KEY:name}):
                value=c.context()
                self.assertEqual(value['root'],c.CONTROL/'f4finish-20261119-v1')
                self.assertEqual(value['stage'],c.CONTROL/'f4-stage-2')
                self.assertEqual(value['token'],f.TOKEN);self.assertEqual(value['worker_token'],f.WORKER_TOKEN)
                self.assertEqual(value['native_pair'],pair);self.assertEqual(value['deadline'],1795143600)
                command=p.system_metadata_bootstrap('/tmp/generated.zip','a'*64,context_name=name)
                compile(command,'<generated-metadata>','exec')
                self.assertLess(command.index(name),command.index('importlib.import_module'))

    def test_native_profiles_cannot_borrow_rm_or_wrong_memory(self):
        from tools.okx_overnight import f4_production18_native as n
        with patch.object(n,'CONTEXT',dict(name=c.FINISH_NAME)),patch.object(n,'ROOT',c.CONTROL/'generated'):
            for attempt,memory in ((14,2),(15,1),(16,2),(17,1)):
                self.assertEqual(n.folder_for(attempt,memory).name,'native-%d-%dg'%(attempt,memory))
            for attempt,memory in ((12,2),(13,1),(14,1),(15,2),(16,1),(17,2),(18,2)):
                with self.subTest(attempt=attempt,memory=memory),self.assertRaises(AssertionError):n.folder_for(attempt,memory)


if __name__=='__main__':unittest.main()
