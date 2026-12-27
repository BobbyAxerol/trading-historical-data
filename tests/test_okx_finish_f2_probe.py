"""Pure generated command/kernel facts, NOT actual Linux-user qualification."""
from copy import deepcopy
import hashlib
from pathlib import Path
import unittest

from tools.okx_overnight import f_finish_budget as f,f_finish_f2_probe as p


def params():
    cases=[dict(symbol=c+'-USDT-SWAP',start_ms=0,end_ms=3600000,coverage_rows=100000,expected_rows=60)
        for c in ('BTC','ETH','SOL','BNB','DOGE')]
    cases.append(dict(cases[1],start_ms=3600000,end_ms=7200000))
    wheel='crypto/okx/ohlcv/old/primus_historical_market_data-0.1.0rc12-py3-none-any.whl'
    files=[str(p.STORAGE/value) for value in (wheel,p.PREFIX+'/release.json',p.PREFIX+'/index.sqlite',
        p.PREFIX+'/snapshots.jsonl',p.PREFIX+'/qualification.json',p.PREFIX+'/fixture/part-00000000.parquet',
        '_primus_metadata/release_manifest.json')]
    return dict(mode='shadow',username='thanhvuong',uid=1001,gid=1001,groups=[996,1001],
        deadline_epoch=f.DEADLINE,artifact_reference=dict(path=wheel,sha256='a'*64,version='0.1.0rc12'),
        snapshot_reference=dict(path=p.PREFIX+'/release.json',sha256='b'*64),manifest_sha256='c'*64,
        canonical_manifest_sha256='d'*64,shadow_root=str(p.STORAGE/p.PREFIX/'_reader_shadow'),
        cases=cases,public_files=files,public_directories=[str(p.STORAGE),str(p.STORAGE/'_primus_metadata'),str(p.STORAGE/p.PREFIX)])


def facts(value):
    limits={'cpu.max':'100000 100000','memory.max':str(2*p.GIB),'memory.swap.max':'0','pids.max':'128'}
    return dict(relative=p.CGROUP+'/'+p.NAME+value['mode']+'-'+value['username']+'.service',
        status=dict(NoNewPrivs='1',**{k:'0000000000000000' for k in ('CapEff','CapPrm','CapBnd','CapAmb')}),
        interfaces={'lo'},own=deepcopy(limits),phase=deepcopy(limits),
        parent={'cpu.max':'300000 100000','memory.max':str(8*p.GIB)})


class F2ProbeTests(unittest.TestCase):
    def test_exact_shadow_and_post_user_commands_compile_without_execution(self):
        source=Path(p.__file__).read_bytes();digest=hashlib.sha256(source).hexdigest()
        for mode in ('shadow','post'):
            value=params();value['mode']=mode
            self.assertEqual(p.config(value,now=f.ACTIVATED+200),p.STORAGE/value['artifact_reference']['path'])
            command=p.native_argv(value,source,source_sha256=digest,now=f.ACTIVATED+200)
            self.assertEqual(command[:3],['sudo','-n','systemd-run'])
            self.assertIn('--property=ReadWritePaths='+str(p.STORAGE),command)
            self.assertIn('/home/thanhvuong/pool_alpha/.venv/bin/python',command)
            self.assertIn('--property=Slice='+p.SLICE,command)
            compile(command[command.index('-c')+1],'<F2 frozen user probe>','exec')

    def test_arbitrary_field_home_path_private_source_or_other_snapshot_refuse(self):
        for change in (lambda v:v.update(extra=True),lambda v:v['public_files'].append('/etc/passwd'),
                       lambda v:v['public_directories'].append('/home/thanhvuong'),
                       lambda v:v.update(shadow_root='/tmp/shadow'),
                       lambda v:v['artifact_reference'].update(path='../x.whl'),
                       lambda v:v['snapshot_reference'].update(path='old/release.json')):
            value=params();change(value)
            with self.subTest(change=change),self.assertRaises(ValueError):p.config(value,now=f.ACTIVATED+200)

    def test_caps_wrong_groups_time_and_quiet_repeated_query_refuse(self):
        for change in (lambda v:v.update(uid=True),lambda v:v.update(groups=[1001]),
                       lambda v:v.update(deadline_epoch=f.DEADLINE+1),
                       lambda v:v['cases'][0].update(end_ms=7200000,expected_rows=120),
                       lambda v:v['cases'].__setitem__(-1,deepcopy(v['cases'][1]))):
            value=params();change(value)
            with self.subTest(change=change),self.assertRaises(ValueError):p.config(value,now=f.ACTIVATED+200)

    def test_shared_phase_not_multiplied_by_users_and_kernel_drift_refuses(self):
        value=params();observed=facts(value);verified=p.security(value,**observed)
        self.assertEqual(verified['aggregate_cpus'],1)
        for change in (lambda v:v['own'].update(**{'memory.max':str(4*p.GIB)}),
                       lambda v:v['phase'].update(**{'cpu.max':'200000 100000'}),
                       lambda v:v['status'].update(CapEff='0000000000000001'),
                       lambda v:v.update(interfaces={'lo','eth0'}),
                       lambda v:v.update(relative=v['relative'].replace('-shadow-','-post-'))):
            observed=facts(value);change(observed)
            with self.subTest(change=change),self.assertRaises(ValueError):p.security(value,**observed)

    def test_source_pin_and_json_bounds_cannot_be_bypassed(self):
        with self.assertRaises(ValueError):p.native_argv(params(),b'print(1)',source_sha256='0'*64,now=f.ACTIVATED+200)
        value=params();value['cases'][0]['expected_rows']=True
        with self.assertRaises(ValueError):p.config(value,now=f.ACTIVATED+200)


if __name__=='__main__':unittest.main()
