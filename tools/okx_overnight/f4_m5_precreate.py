"""One real CREATE/inspect and NO START; not kernel/market proof."""
import json
import os
from pathlib import Path
import resource
import signal
import subprocess
import time
from tools.okx_overnight import f4r_context as c,f4complete_m5_authority as a
from tools.okx_overnight import f4_production18_runtime as r,f4_production18_control as ctl
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json

FOLDER=c.CONTROL/'f4-m5-precreate'
if c.context() and c.context()['name'] in c.NOW_CONTEXTS:
    a=c.authority_module(c.context()['name'])
    FOLDER=c.CONTROL/'f4-now-precreate'
    if c.context()['name'] in c.JOURNAL_CONTEXTS:FOLDER=c.CONTROL/'f4-journal-precreate'
    if c.context()['name'] in c.UNIVERSE_CONTEXTS:FOLDER=c.CONTROL/'f4-full-precreate'
    if c.context()['name'] in (c.RECEIPT_NAME,*c.PIN_CONTEXTS):FOLDER=c.context()['root']/'precreate'
    if c.context()['name'] in c.GAP_CONTEXTS:FOLDER=c.context()['root']/'precreate'
    if c.context()['name'] in c.CLOCK_CORRECTED_CONTEXTS:FOLDER=c.context()['root']/'precreate-corrected'
    if c.context()['name']==c.PRODUCER_NAME:FOLDER=c.context()['root']/'precreate-producer-contract'
    if c.context()['name'] in c.REWINDOW_CONTEXTS:FOLDER=c.context()['root']/'precreate-rewindow'

def candidate_name():
    if c.context()['name']==c.CLOSEOUT_28_NAME:return 'primus-hmd-okx-f4-closeout28-precreate'
    if c.context()['name']==c.REENTRY_NAME:return 'primus-hmd-okx-f4-reentry-precreate'
    if c.context()['name'] in c.CPU_CONTEXTS:return 'primus-hmd-okx-f4-cpu-contract26-precreate'
    if c.context()['name']==c.MIRROR_NAME:return 'primus-hmd-okx-f4-shared-mirror26-precreate'
    if c.context()['name']==c.FASTPATH_NAME:return 'primus-hmd-okx-f4-fastpath26-precreate'
    """Explicit fresh producer name; production names and validator unchanged."""
    if c.context()['name']==c.DATED_RECOVERY_NAME:return 'primus-hmd-okx-f4-dated26-recovery-precreate'
    if c.context()['name']==c.DATED_NAME:return 'primus-hmd-okx-f4-dated26-precreate'
    if c.context()['name']==c.PREFREEZE_NAME:return 'primus-hmd-okx-f4-cache-prefreeze25-precreate'
    if c.context()['name']==c.CACHE_NAME:return 'primus-hmd-okx-f4-utc-cache25-precreate'
    if c.context()['name']==c.UTC_NAME:return 'primus-hmd-okx-f4-utc25-precreate'
    if c.context()['name']==c.REPLACEMENT_NAME:return 'primus-hmd-okx-f4-replacement25-precreate'
    if c.context()['name']==c.BINDING_NAME:return 'primus-hmd-okx-f4-binding-repair-precreate'
    if c.context()['name'] in c.SINGLE_CONTEXTS:
        return 'primus-hmd-okx-f4-single-'+('corrected-' if c.context()['name']==c.SINGLE_CORRECTED_NAME else '')+'precreate'
    if c.context()['name'] in c.WINDOW_CONTEXTS:
        return 'primus-hmd-okx-f4-window-'+('corrected-' if c.context()['name']==c.WINDOW_CORRECTED_NAME else '')+'precreate'
    if c.context()['name']==c.BOOTSTRAP_NIGHT_NAME:return 'primus-hmd-okx-f4-bootstrap-night-precreate'
    if c.context()['name'] in c.REWINDOW_CONTEXTS:
        return 'primus-hmd-okx-f4-rewindow-'+('corrective-' if c.context()['name']==c.REWINDOW_CORRECTED_NAME else '')+'precreate'
    if c.context()['name']==c.PRODUCER_NAME:
        return 'primus-hmd-okx-f4-stage9-producer-contract-precreate'
    suffix='-gap-precreate' if c.context()['name'] in c.GAP_CONTEXTS else '-pin-precreate' if c.context()['name'] in c.PIN_CONTEXTS else '-receipt-precreate' if c.context()['name']==c.RECEIPT_NAME else '-precreate'
    if c.context()['name']==c.PINJOIN_NAME:suffix='-pin-join-precreate'
    if c.context()['name'] in c.CLOCK_CONTEXTS:
        suffix='-stage9-clock'+('-corrected' if c.context()['name'] in c.CLOCK_CORRECTED_CONTEXTS else '')+'-precreate'
    return r.container_name('canary')+suffix

def available_name(name,existing):
    import re
    assert re.fullmatch('primus-hmd-okx-f4-[a-z0-9-]{1,48}',name),'F4_PRECREATE_EXACT_NAME_BOUND'
    assert type(existing) is list and all(type(v) is str for v in existing)
    assert name not in existing,'F4_PRECREATE_NAME_COLLISION_RETAIN_OLD'
    return name

def checked(value,*,argv,source,pin):
    from tools.okx_overnight.f4_production18_protocol import IMAGE
    host,state=value['HostConfig'],value['State']
    assert value['Image']==IMAGE and len(value['Id'])==64 and value['RestartCount']==0
    assert state['Status']=='created' and not state['Running'] and state['Pid']==0
    assert not state['OOMKilled'] and not state['Error']
    assert state['StartedAt']=='0001-01-01T00:00:00Z'
    assert value['Config']['Cmd']==argv[argv.index(IMAGE)+1:]
    assert value['Config']['Entrypoint']==['python'] and value['Config']['User']=='1000:1000'
    assert value['Name']=='/'+argv[argv.index('--name')+1]
    assert host['NanoCpus']==10**9 and host['Memory']==host['MemorySwap']==2*1024**3
    assert host['PidsLimit']==128 and host['ReadonlyRootfs'] and host['NetworkMode']=='bridge'
    assert host['RestartPolicy']['Name']=='no' and host['CapDrop']==['ALL']
    assert host['SecurityOpt']==['no-new-privileges'] and host['CgroupParent']=='primus-build.slice'
    actual={v['Destination']:(v['Source'],v['RW']) for v in value['Mounts']}
    assert actual==r.profile.mount_map(str(source))
    assert r.sha(r.read(source))==pin
    return dict(status='ACTUAL_CREATE_INSPECT_NO_START_NOT_KERNEL_OR_MARKET_PROOF',
        container_id=value['Id'],source_zip_sha256=pin,provider_requests=0,started=False)

def run():
    from tools.okx_overnight.f4_host_profile import enforce
    window=c.context()['name'] in (*c.WINDOW_CONTEXTS,*c.SINGLE_CONTEXTS)
    cpu_cap,read_cap,output_cap=(20,128*1024**2,4*1024**2) if window else (10,32*1024**2,2*1024**2)
    enforce();resource.setrlimit(resource.RLIMIT_CPU,(cpu_cap-1,cpu_cap));signal.alarm(60)
    assert c.context()['name'] in (*c.M5_CONTEXTS,*c.NOW_CONTEXTS) and time.time()<c.context()['prep_end']-70
    assert not FOLDER.exists() and not r.STAGE.exists()
    cfg=ctl.qualified_source()
    if c.context()['name']==c.FIT_NAME:
        old=c.CONTROL/'f4-source-gap-recovery-20261120-v1/precreate'
        terminal=json.loads(r.read(old/'terminal.json',65536));intent=json.loads(r.read(old/'intent.json',65536))
        from tools.okx_overnight.f4fit_authority import OLD_WINNING_ZIP
        actual=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',terminal['container_id']],timeout=15))[0]
        checked(actual,argv=intent['command'],source=old/'source.zip',pin=OLD_WINNING_ZIP)
    # Real production producer/validator for both modes BEFORE any IO.
    config=dict(source_path=str(r.STAGE/'source.zip'),source_zip_sha256=cfg['source_zip_sha256'])
    for mode in ('canary','scheduled'):r.precreate_shape(config,mode)
    name=candidate_name()
    names=subprocess.check_output(['sudo','-n','docker','ps','-a','--format','{{.Names}}'],timeout=15)
    assert len(names)<=65536
    available_name(name,names.decode().splitlines())
    FOLDER.mkdir(mode=0o700)
    source=FOLDER/'source.zip';exclusive_bytes(source,r.read(ctl.NATIVE/'source.zip'))
    relative=(r.STAGE/'canary').relative_to(r.CONTROL).as_posix()
    argv=r.profile.create_argv(mode='canary',name=name,
        source=str(source),command=r.frozen_bootstrap(cfg['source_zip_sha256'],relative,'0'*64))
    exclusive_json(FOLDER/'intent.json',dict(command=argv,source_zip_sha256=cfg['source_zip_sha256'],
        mode='canary',production_source_path=config['source_path'],production_names=
        [r.container_name(v) for v in ('canary','scheduled')],start_authorized=False))
    cid=subprocess.check_output(argv,timeout=20).decode().strip()
    assert len(cid)==64
    exclusive_json(FOLDER/'create.json',dict(container_id=cid))
    value=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',cid],timeout=15))[0]
    exclusive_json(FOLDER/'inspect.json',value)
    result=checked(value,argv=argv,source=source,pin=cfg['source_zip_sha256'])
    from tools.okx_overnight.a1_meter import allocation,process_io
    usage=resource.getrusage(resource.RUSAGE_SELF);cost=allocation(FOLDER)
    absolute_read=process_io()['rchar']
    assert usage.ru_utime+usage.ru_stime<cpu_cap and absolute_read<=read_cap
    assert cost['output_bytes']+16384<=output_cap
    exclusive_json(FOLDER/'terminal.json',dict(result,argv_sha256=r.sha(r.finite.encoded(argv)),
        actual_cpu_seconds=usage.ru_utime+usage.ru_stime,retained_output_bytes=cost['output_bytes'],
        **(dict(absolute_process_read_bytes=absolute_read,absolute_read_cap_bytes=read_cap) if window else {})))
    print(json.dumps(result))

def require_pass(pin):
    value=json.loads(r.read(FOLDER/'terminal.json',65536))
    assert value['status']=='ACTUAL_CREATE_INSPECT_NO_START_NOT_KERNEL_OR_MARKET_PROOF'
    assert value['source_zip_sha256']==pin and value['provider_requests']==0 and value['started'] is False
    intent=json.loads(r.read(FOLDER/'intent.json',65536));argv=intent['command']
    assert r.sha(r.finite.encoded(argv))==value['argv_sha256']
    observed=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',value['container_id']],timeout=15))[0]
    checked(observed,argv=argv,source=FOLDER/'source.zip',pin=pin)
    return value

if __name__=='__main__':run()
