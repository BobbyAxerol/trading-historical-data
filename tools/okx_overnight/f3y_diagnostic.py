"""One normal-slot preparation diagnostic chain; no final certification."""
import hashlib,io,json,os,resource,subprocess,time,zipfile
from tools.okx_overnight import f3y_host as h,f_finish_f3y_budget as b,f_finish_activation as a
from tools.okx_overnight import f3_env_native as frozen
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json
from tools.okx_overnight.n02_tests import normal_slot
from tools.okx_overnight import a1_meter as meter

def run():
    normal_slot();assert os.getuid()==1000;h.old.cap_controller();b.predecessors();cfg=h.checked('diagnostic')
    reg,native,pub,plans=h.retained();root=b.ROOT/'preparation-1';assert not root.exists();root.mkdir(mode=0o700)
    raw,pins=h.source('diagnostic');exclusive_bytes(root/'source.zip',raw)
    with zipfile.ZipFile(io.BytesIO(raw)) as z:z.extractall(root/'source')
    h.start_phase();base=h.phase_cpu();guard=h.guard_factory(reg,root=b.ROOT,phase_base=base,cpu_cap=90,read_cap=256*h.MIB)
    # Native helper is the admitted frozen stdlib kernel, not an installed reader.
    helper=a.read(root/'source/tools/okx_overnight/f3_env_native.py',32768)
    unit=a.read(root/'source/tools/okx_overnight/f3y_diagnostic_native.py',32768)
    assert hashlib.sha256(helper).hexdigest()==pins['tools/okx_overnight/f3_env_native.py']
    text=unit.decode().replace('from tools.okx_overnight.f3_env_native import kernel',
        "scope={'__name__':'_frozen_kernel'};exec(compile("+repr(helper.decode())+",'<frozen-F3-kernel>','exec'),scope);kernel=scope['kernel']")
    users=h.c2.users();receipts={}
    for user in ('bobby','thanhvuong'):
        guard();params=dict(user=user,venv='.venv',mode='diagnostic',unit=h.NAME+'diagnostic-'+user,
            groups=users[user]['groups'],deadline_epoch=b.DEADLINE,
            config_sha256={__import__('pathlib').Path(c['path']).name:c['after_sha256'] for c in plans['users'][user]['plan']['changes']})
        argv=h.unit_argv(user,'.venv','diagnostic',text.encode(),params)
        result=h.invoke(argv,root/('diagnostic-'+user+'.log'),params['unit'],guard)
        assert result['status']=='F3Y_ACTUAL_OFFLINE_LOCK_DIAGNOSTIC_NOT_CERTIFICATION'
        exclusive_json(root/('diagnostic-'+user+'.json'),result);receipts[user]=result
    exclusive_json(root/'diagnostic-completion.json',dict(status='F3Y_DIAGNOSTICS_CAPTURED_NOT_CERTIFICATION',
        source_sha256=cfg['source_zip_sha256'],users=list(receipts),phase_cpu_seconds=h.phase_cpu()-base,
        controller_cpu_seconds=resource.getrusage(resource.RUSAGE_SELF).ru_utime+resource.getrusage(resource.RUSAGE_SELF).ru_stime,
        controller_read_bytes=meter.process_io()['rchar'],finished_epoch=time.time()))
    return 0
if __name__=='__main__':raise SystemExit(run())
