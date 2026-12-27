import copy
import importlib.util
from pathlib import Path
import unittest

SPEC=importlib.util.spec_from_file_location('resume_stop',Path(__file__).resolve().parents[1]/'tools/hmd_volume_resume_stop.py')
s=importlib.util.module_from_spec(SPEC);SPEC.loader.exec_module(s)


class StopTests(unittest.TestCase):
    def fixture(self):
        name='primus-hmd-okx-derivatives30-volume-20261110-a3'
        return dict(container=name),dict(Name='/'+name,Image=s.IMAGE,Config=dict(User='1000:1000'),
            Args=['-I','-B','/output/'+s.NAME+'/bootstrap.py','run'])
    def test_exact_worker_only(self):
        d,i=self.fixture();s.valid_target(d,i)
        for key,value in [('Name','/another'),('Image','other-image'),('Args',['run'])]:
            bad=copy.deepcopy(i);bad[key]=value
            with self.assertRaises(RuntimeError):s.valid_target(d,bad)
    def test_no_other_container_or_root_worker(self):
        d,i=self.fixture();d['container']='another';i['Name']='/another'
        with self.assertRaises(RuntimeError):s.valid_target(d,i)
        d,i=self.fixture();i['Config']['User']='root'
        with self.assertRaises(RuntimeError):s.valid_target(d,i)
    def test_stop_never_forces_signals(self):
        text=Path(s.__file__).read_text()
        self.assertNotIn("docker('kill'",text);self.assertNotIn("docker('stop'",text)
        self.assertIn('checkpoint-pause.request.json',text)
        self.assertIn("reason='OWNER_REQUESTED'",text)


if __name__=='__main__':unittest.main()
