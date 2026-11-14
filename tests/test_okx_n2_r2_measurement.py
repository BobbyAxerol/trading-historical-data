import unittest
from tools.okx_overnight import n2_r2_measurement as m


class CacheAdmissionTests(unittest.TestCase):
    def stats(self,**kw):
        result=dict(file=4*m.GIB,shmem=0,file_dirty=0,file_writeback=0,file_mapped=0)
        result.update(kw);return result

    def test_clean_unmapped_cache_can_be_reclaimed_without_changing_ceiling(self):
        value=m.memory_admission(5*m.GIB,self.stats(),memory_max=8*m.GIB)
        self.assertEqual(value['nonreclaimable_bytes'],m.GIB)
        self.assertEqual(value['shared_memory_max_bytes'],8*m.GIB)
        self.assertFalse(value['cache_eviction_command'])

    def test_anon_and_dirty_mapped_shared_or_protected_cache_not_ignored(self):
        for changes in ({'file_dirty':2*m.GIB},{'file_writeback':2*m.GIB},
                        {'shmem':2*m.GIB},{'file_mapped':2*m.GIB}):
            with self.assertRaises(Exception):m.memory_admission(6*m.GIB,self.stats(**changes),memory_max=8*m.GIB)
        with self.assertRaises(Exception):m.memory_admission(5*m.GIB,self.stats(),memory_max=8*m.GIB,child_protected=True)

    def test_other_limit_or_missing_invalid_counters_refuse(self):
        for stats in ({},self.stats(file=-1),self.stats(file=7*m.GIB)):
            with self.assertRaises(Exception):m.memory_admission(5*m.GIB,stats,memory_max=8*m.GIB)
        with self.assertRaises(Exception):m.memory_admission(5*m.GIB,self.stats(),memory_max=16*m.GIB)


if __name__=='__main__':unittest.main()
