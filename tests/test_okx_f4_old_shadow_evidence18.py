"""Generated manager/kernel content fixtures, NOT actual execution proof."""
from copy import deepcopy
import unittest
from tools.okx_overnight import f4_old_shadow_evidence18 as e


def fixture():
    pin='a'*64;unit='primus-fixture.service';gib=1024**3
    config=dict(unit=unit[:-8],source_zip_sha256=pin,params=dict(manifest_sha256='b'*64),
        reservation=dict(deadline_epoch=400))
    kernel=dict(uid=1000,euid=1000,interfaces=['lo'],no_new_privileges='1',root_readonly=False,
        capabilities_effective='0'*16,capabilities_permitted='0'*16,capabilities_bounding='0'*16,
        cgroup_path='/sys/fs/cgroup/primus.slice/primus-build.slice/'+unit,
        cgroup=dict(**{'cpu.max':'100000 100000','memory.max':str(2*gib),
            'memory.swap.max':'0','pids.max':'128'},oom_kill=0),source_zip_sha256=pin,
        collected_epoch_ns=110000000000)
    report=dict(status='PASS_OLD_COST_ONLY',failure=None,kernel=kernel,source_zip_sha256=pin,
        manifest_sha256='b'*64,cpu_seconds=129,read_decode_bytes=3*gib,wall_seconds=153,
        payload=dict(status='F4_WHOLE_OLD_SHADOW_COST_NOT_COMMISSIONING',inventory_files=9752,
            staged=dict(files=9752,payload_copied=False,manifest_changed=False),
            queries=[dict(dataset_id=str(n)) for n in range(6)],measured=[dict(phase=p) for p in (
                'whole_original_inventory_registration','whole_original_hash_and_same_inode_shadow',
                'six_original_sdk_tail_queries','six_private_shadow_sdk_tail_queries')]))
    terminal=dict(status='STOP_RETAINED',failure='AssertionError()',original_budget=dict(pending=0),
        market_starts=0,finished_epoch=310)
    records=[dict(UNIT=unit,_BOOT_ID='boot',INVOCATION_ID='invocation',MESSAGE_ID=k,
        __REALTIME_TIMESTAMP=str(t*1000000),MESSAGE=(unit+': Deactivated successfully.') if k==e.STOP else '',
        CPU_USAGE_NSEC='130000000000') for k,t in ((e.START,100),(e.STARTED,101),(e.STOP,300),(e.CPU,301))]
    return config,report,terminal,records


class EvidenceTests(unittest.TestCase):
    def check(self,values):return e.validate(*values,boot='boot',source_pin='a'*64,now=320)

    def test_actual_measurement_never_relabels_original_controller_stop(self):
        values=fixture();before=deepcopy(values);result=self.check(values)
        self.assertEqual(values,before);self.assertEqual(result['actual_manager_cpu_seconds'],130)
        self.assertFalse(result['consumer_released']);self.assertFalse(result['updater_commissioned'])

    def test_wrong_execution_profile_invocation_and_time_refused(self):
        for fault in ('unit','boot','invocation','exit','duplicate','cpu','clock','source','kernel','pending','missing'):
            with self.subTest(fault=fault):
                config,report,terminal,records=fixture()
                if fault=='unit':records[0]['UNIT']='other.service'
                if fault=='boot':records[0]['_BOOT_ID']='old-boot'
                if fault=='invocation':records[0]['INVOCATION_ID']='other'
                if fault=='exit':records[2]['MESSAGE']='Failed'
                if fault=='duplicate':records[1]=dict(records[0])
                if fault=='cpu':records[3]['CPU_USAGE_NSEC']='128000000000'
                if fault=='clock':config['reservation']['deadline_epoch']=290
                if fault=='source':report['source_zip_sha256']='0'*64
                if fault=='kernel':report['kernel']['cgroup']['memory.swap.max']='max'
                if fault=='pending':terminal['original_budget']['pending']=1
                if fault=='missing':records.pop()
                with self.assertRaises(AssertionError):self.check((config,report,terminal,records))
