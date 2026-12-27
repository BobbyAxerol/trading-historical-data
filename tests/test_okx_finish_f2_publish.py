"""Pure package registration/kernel/fence/command fixtures, not execution."""
from copy import deepcopy
import unittest

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import f_finish_budget as f,f_finish_f2_publish as p


def registration():
    return dict(schema='HMD_F2_NATIVE_PUBLICATION_V1',caps=deepcopy(p.CAPS),
        worker_registration_sha256='a'*64,source_zip_sha256='b'*64,result_sha256='c'*64,
        actual_terminal_sha256='d'*64,container_id='e'*64,manifest_sha256='f'*64,
        deadline_epoch=f.ACTIVATED+86400,f_deadline_epoch=f.DEADLINE,phase_cpu_start_seconds=10.)


def facts():
    own={'cpu.max':'100000 100000','memory.max':str(2*f.GIB),'memory.swap.max':'0','pids.max':'128'}
    return dict(relative=p.UNIT,status=dict(NoNewPrivs='1',**{k:'0000000000000000'
        for k in ('CapEff','CapPrm','CapBnd','CapAmb')}),interfaces={'lo'},own=deepcopy(own),
        phase=deepcopy(own),parent={'cpu.max':'300000 100000','memory.max':str(8*f.GIB)})


def usage():
    return dict(now=f.ACTIVATED+1000,started=f.ACTIVATED+100,phase_cpu=20.,rchar=20,logical=30,
        original_allocation=dict(output_bytes=40*f.GIB,temp_bytes=8*f.GIB),
        allocation=dict(output_bytes=41*f.GIB,temp_bytes=8*f.GIB+1024))


class F2PublishTests(unittest.TestCase):
    def test_exact_package_config_command_and_generated_code_without_start(self):
        reg=registration();self.assertIs(p.registration(reg,now=f.ACTIVATED+200),reg)
        command=p.native_argv('1'*64,reg,now=f.ACTIVATED+200)
        self.assertEqual(command[:3],['sudo','-n','systemd-run'])
        for value in ('--property=PrivateNetwork=yes','--property=CPUQuota=100%',
                      '--property=MemoryMax=2G','--property=Slice=primus-build-hmdf2release.slice'):
            self.assertIn(value,command)
        self.assertTrue(any(value.startswith('--property=ReadWritePaths=') and '/storage' not in value for value in command))
        compile(command[command.index('-c')+1],'<F2 finite package entry>','exec')

    def test_caps_clock_pin_extra_fields_and_nonfinite_refuse(self):
        for change in (lambda v:v.update(extra=1),lambda v:v['caps'].update(publication_cpu_seconds=6001),
            lambda v:v.update(manifest_sha256='not a pin'),lambda v:v.update(f_deadline_epoch=f.DEADLINE+1),
            lambda v:v.update(deadline_epoch=f.DEADLINE+1),lambda v:v.update(phase_cpu_start_seconds=-1),
            lambda v:v.update(phase_cpu_start_seconds=float('nan'))):
            value=registration();change(value)
            with self.subTest(change=change),self.assertRaises((QualificationError,f.Refused)):
                p.registration(value,now=f.ACTIVATED+200)

    def test_actual_package_kernel_and_shared_slice_are_required(self):
        verified=p.security(**facts());self.assertEqual(verified['aggregate_cpus'],1)
        for change in (lambda v:v.update(relative='/another.service'),lambda v:v.update(interfaces={'lo','eth0'}),
            lambda v:v['phase'].update(**{'memory.max':str(4*f.GIB)}),
            lambda v:v['own'].update(**{'memory.swap.max':'max'}),
            lambda v:v['status'].update(CapBnd='0000000000000001'),
            lambda v:v['parent'].update(**{'cpu.max':'400000 100000'})):
            value=facts();change(value)
            with self.subTest(change=change),self.assertRaises(QualificationError):p.security(**value)

    def test_child_logical_reservation_is_added_not_hidden_by_max(self):
        value=p.costs(registration(),**usage())
        self.assertEqual(value['read_bytes_charged'],50)
        self.assertEqual(value['phase_cpu_seconds'],10.)
        self.assertEqual(value['all_f2_root_allocation']['output_bytes'],41*f.GIB)
        self.assertFalse(value['consumer_released'])

    def test_whole_original_output_scratch_not_reset_or_double_credited(self):
        for change in (lambda v:v['allocation'].update(output_bytes=45*f.GIB),
                       lambda v:v['allocation'].update(temp_bytes=9*f.GIB),
                       lambda v:v['original_allocation'].update(output_bytes=49*f.GIB),
                       lambda v:v['original_allocation'].update(temp_bytes=33*f.GIB)):
            value=usage();change(value)
            with self.subTest(change=change),self.assertRaises(QualificationError):p.costs(registration(),**value)

    def test_cpu_clock_and_read_bounds_hold_with_finalization_reserve(self):
        for change in (lambda v:v.update(phase_cpu=9.),lambda v:v.update(phase_cpu=5410.),
                       lambda v:v.update(now=f.ACTIVATED+86400-119),
                       lambda v:v.update(now=f.ACTIVATED+12000),
                       lambda v:v.update(rchar=p.READ_CAP,logical=1),lambda v:v.update(rchar=float('inf'))):
            value=usage();change(value)
            with self.subTest(change=change),self.assertRaises(QualificationError):p.costs(registration(),**value)


if __name__=='__main__':unittest.main()
