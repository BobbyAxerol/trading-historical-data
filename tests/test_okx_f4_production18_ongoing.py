"""Tiny source-content/arithmetical fixtures, NOT real ongoing acceptance."""
from copy import deepcopy
import unittest
from unittest.mock import patch

from tools.okx_overnight import f4_production18_ongoing as p


class OngoingCoordinatorTests(unittest.TestCase):
    def config(self):
        return dict(schema=p.CONFIG_SCHEMA, source_zip_sha256='1'*64, accepted_control_sha256='2'*64,
            commissioning_certificate_sha256='3'*64, activation_binding='4'*64, scope_sha256='5'*64,
            growth_baseline_sha256='6'*64, manifest_sha256='7'*64,
            work_limits={mode:p.daily.costs(cpu_millis=600000, wall_millis=600000,
                read_bytes=2*p.GIB, output_bytes=32*p.MIB) for mode in p.n2_services.MODES})

    def frontier(self):
        return dict(schema=p.FRONTIER_SCHEMA, initial_manifest_sha256='7'*64, current_manifest_sha256='7'*64,
            previous_cycle=None, publication_sha256=None, settlement_sha256=None, certificate_sha256='3'*64)

    def test_exact_three_protected_mode_limits_not_new_get_pool_or_finite_clock(self):
        value=self.config();self.assertEqual(p.checked_config(value),value)
        for key,change in (('finite_token','a'*64),('deadline_epoch',123)):
            bad=deepcopy(value);bad[key]=change
            with self.assertRaises(ValueError):p.checked_config(bad)
        for key,number in (('requests',1),('read_bytes',p.consumer.DECODE),('cpu_millis',True)):
            bad=deepcopy(value);bad['work_limits']['venue'][key]=number
            with self.subTest(key=key),self.assertRaises(ValueError):p.checked_config(bad)

    def test_root_seed_cannot_adopt_new_latest_or_partial_chain(self):
        value=self.frontier();p.checked_frontier(value,self.config())
        for key,change in (('current_manifest_sha256','8'*64),('certificate_sha256','9'*64),
                ('publication_sha256','a'*64),('initial_manifest_sha256','a'*64)):
            bad=deepcopy(value);bad[key]=change
            with self.subTest(key=key),self.assertRaises(ValueError):p.checked_frontier(bad,self.config())
        value.update(current_manifest_sha256='8'*64,previous_cycle='9'*64,
            publication_sha256='a'*64,settlement_sha256='b'*64)
        p.checked_frontier(value,self.config())

    def test_read_meter_uses_max_host_plus_decode_and_independent_work_not_sum_same_host(self):
        m=object.__new__(p.Meter);m.before=dict(process_tree_cpu_seconds=2,process_io=dict(rchar=100))
        m.cgroup_before=1000;m._cpu=lambda:4000;m.logical=p.daily.costs(read_bytes=500,cpu_millis=4)
        m.decode=7;m.external=p.daily.costs(read_bytes=100,cpu_millis=30)
        m.worker_cpu=40;m.worker_read=200;m.folder=None;m.work=None
        m.last_allocation_facts=dict(output_bytes=20,temp_bytes=1);m.last_allocation=10**30
        m.before_output=10;m.growth_baseline=5;m.output_high=m.growth_high=m.temp_high=0;m.started=0
        facts=dict(process_tree_cpu_seconds=4,process_io=dict(rchar=1100))
        with patch.object(p.meter,'process_measurement',return_value=facts),patch.object(p.time,'time',return_value=2):
            value=m.measure()
        self.assertEqual(value['read_bytes'],1000+7+100+200+p.worker.worker.CODEC_READ_RESERVE)
        self.assertEqual(value['cpu_millis'],3000+4+30+40)
        self.assertEqual(value['output_bytes'],10)

    def test_terminal_measured_delta_is_not_reserved_whole_finalization_cap(self):
        before=p.daily.costs(cpu_millis=100,read_bytes=200,output_bytes=300,wall_millis=400)
        after=p.daily.costs(cpu_millis=112,read_bytes=223,output_bytes=334,wall_millis=445)
        measured=p.finalization_consumed(before,after)
        self.assertEqual(measured,p.daily.costs(cpu_millis=12,read_bytes=23,output_bytes=34,wall_millis=45))
        self.assertEqual(p.COMPLETION_RESERVE,p.daily.costs(cpu_millis=1000,
            read_bytes=4*p.MIB,output_bytes=65536))
        with self.assertRaises(ValueError):p.finalization_consumed(after,before)


if __name__=='__main__':unittest.main()
