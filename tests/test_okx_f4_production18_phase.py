"""Tiny generated arithmetic/resources fixtures, never runtime qualification."""
from pathlib import Path
from types import SimpleNamespace
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import f4_production18_phase as p
from tools.okx_overnight import f_finish_f4_cycle as c


class SourcePhaseTests(unittest.TestCase):
    def test_same_store_cumulative_both_cadences_never_fresh_budget(self):
        store=SimpleNamespace();phase=p.nitro_phase(store);stamp=[0,0,0]
        with patch.object(p,'usage',side_effect=lambda:tuple(stamp)), \
                patch.object(p.signal,'getsignal',return_value=None), \
                patch.object(p.signal,'getitimer',return_value=(0,0)), \
                patch.object(p.signal,'signal'),patch.object(p.signal,'setitimer'):
            phase.start();stamp[:]=[6,7,1024];phase.close()
            self.assertIs(p.nitro_phase(store),phase)
            phase.start();stamp[:]=[12,15,3072];phase.close()
            self.assertEqual(phase.check(force=True),dict(cpu_seconds=15,read_bytes=3072))
        self.assertEqual(p.CAPS['nitro'],(30,64*1024**2))

    def test_decode_and_logical_reads_are_not_hidden_by_small_physical_io(self):
        phase=p.SourcePhase('rfq');phase.total=[1,2,3];phase.logical=11;phase.decode=7
        self.assertEqual(phase.check(force=True),dict(cpu_seconds=2,read_bytes=18))
        self.assertEqual(p.CAPS['rfq'],(90,256*1024**2))

    def test_cgroup_cpu_stop_and_failed_allowance_cannot_restart(self):
        phase=p.SourcePhase('nitro');phase.active=True;phase.before=(0,0,0)
        with patch.object(p,'usage',return_value=(1,30,1)):
            with self.assertRaisesRegex(QualificationError,'CPU_READ_STOP'):phase.check(force=True)
        phase.active=False
        with self.assertRaisesRegex(QualificationError,'NO_RESET'):phase.start()

    def test_original_cycle_guard_counts_wire_raw_and_metadata_not_just_candidate(self):
        with tempfile.TemporaryDirectory() as name:
            root=Path(name).resolve();(root/'wire').mkdir();(root/'wire/raw').write_bytes(b'x')
            cycle=object.__new__(c.Cycle);cycle.s=SimpleNamespace(folder=root)
            cycle._session_guard=lambda *a,**k:None;cycle._allocation_checked=0
            cycle.old_phase=p.SourcePhase('worker_old')
            cycle.candidate_high_water=cycle.temp_high_water=0
            with patch.object(c,'CANDIDATE_BYTES',8192):
                cycle._candidate_guard(force=True)
                self.assertGreaterEqual(cycle.candidate_high_water,4096)
                with self.assertRaisesRegex(QualificationError,'STOP_RETAINED'):
                    cycle._candidate_guard(8192,force=True)
            self.assertTrue((root/'wire/raw').exists())

    def test_worker_old_freeze_allocator_union_share_one_envelope_and_codec_once(self):
        phase=p.SourcePhase('worker_old');phase.decode=512*1024**2;stamp=[0,0,0]
        with patch.object(p,'usage',side_effect=lambda:tuple(stamp)), \
                patch.object(p.signal,'getsignal',return_value=None), \
                patch.object(p.signal,'getitimer',return_value=(0,0)), \
                patch.object(p.signal,'signal'),patch.object(p.signal,'setitimer'):
            for cpu,read in ((10,100),(20,200),(35,300)):
                with phase.scope():stamp[:]=[stamp[0]+cpu,stamp[1]+cpu,stamp[2]+read]
                stamp[:]=[stamp[0]+100,stamp[1]+100,stamp[2]+10000] # excluded bridge
            value=phase.check(force=True)
        # Only active scopes count; importantly no budget/codec reset at each
        # scope and no substituted zero cost for the original common union.
        self.assertEqual(value['cpu_seconds'],65)
        self.assertEqual(value['read_bytes'],512*1024**2+600)
        self.assertEqual((phase.cpu_limit,phase.read_limit),(92.677285,3528086653))


if __name__=='__main__':unittest.main()
