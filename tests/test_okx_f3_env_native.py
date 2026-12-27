"""Generated own-site metadata cases, NOT real install/user qualification."""
from pathlib import Path
import tempfile
import unittest
from tools.okx_overnight import f3_env_native as n,f_finish_f3_env as contract

class NativeEnvironmentTests(unittest.TestCase):
    def setUp(self):
        folder=tempfile.TemporaryDirectory();self.addCleanup(folder.cleanup);self.site=Path(folder.name)
        self.make('primus_historical_market_data','primus-historical-market-data','0.1.0rc12')
        self.make('quantbt_engine','quantbt-engine','1.0.8')

    def make(self,folder,name,version):
        target=self.site/(folder+'-'+version+'.dist-info');target.mkdir()
        (target/'METADATA').write_text('Metadata-Version: 2.1\nName: '+name+'\nVersion: '+version+'\n')
        (target/'RECORD').write_text(('data_loader.py' if name==contract.NAME else 'quantbt/__init__.py')+',,\n')

    def test_actual_stdlib_distribution_inventory_is_separate_and_bounded(self):
        values,records,old=n.inventory(self.site,contract)
        self.assertEqual(set(values),{contract.NAME,'quantbt-engine'});self.assertEqual(old,['data_loader.py'])
        self.assertEqual(len(records),1);self.assertEqual(values['quantbt-engine']['version'],'1.0.8')

    def test_duplicate_normalized_distribution_refuses(self):
        self.make('duplicate','QuantBT_Engine','1.0.9')
        with self.assertRaises(ValueError):n.inventory(self.site,contract)

    def test_missing_installed_record_refuses(self):
        next(self.site.glob('quantbt*/RECORD')).unlink()
        with self.assertRaises(FileNotFoundError):n.inventory(self.site,contract)

    def test_metadata_symlink_is_not_accepted(self):
        path=next(self.site.glob('quantbt*/METADATA'));copy=self.site/'outside';copy.write_bytes(path.read_bytes());path.unlink();path.symlink_to(copy)
        with self.assertRaises(ValueError):n.inventory(self.site,contract)

    def test_bounded_file_rejects_oversize(self):
        path=self.site/'large';path.write_bytes(b'12345')
        with self.assertRaises(ValueError):n.bounded(path,4)

    def test_unknown_user_rejected_before_any_native_install(self):
        with self.assertRaises((KeyError,ValueError)):n.kernel(dict(user='root'))

if __name__=='__main__':unittest.main()
