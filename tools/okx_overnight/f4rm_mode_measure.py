"""ONE read-only bounded-plan measurement, not market or mode admission.

Run as a script through primus-build AFTER the exact12/13 matching pair.
Only stdlib imports precede loading the authenticated immutable source ZIP.
No container, provider request, environment edit, CAS or timer is started.
The unchanged conservative publication caps are reported, never clamped to
the900second profile or represented as observed execution durations.
"""
import hashlib
import json
import math
import os
from pathlib import Path
import resource
import signal
import subprocess
import sys
import time

REPO=Path('/srv/primus/src/historical-market-data')
ROOT=Path('/mnt/primus_market_data_01/primus/historical-market-data/state/okx_historical/phase_f_finish/20261115-F-v1/f4rm-20261119-v1')
STORAGE=ROOT.parents[4]/'storage'
MIB,GIB=1024**2,1024**3
ZIP='6e864fd868c68fab73236ade538a75b2335d97dcf84c7ed646af32c5a5acf0b4'
IDS='3e7a577616482be888b8cd464951a9c0adabd598fd2556616eac1617cb5a0c87'


def digest(raw):return hashlib.sha256(raw).hexdigest()


def read(path,maximum):
    assert path.resolve()==path and path.is_file() and not path.is_symlink()
    before=path.stat();assert 0<before.st_size<=maximum
    with path.open('rb') as stream:raw=stream.read(maximum+1)
    signature=lambda n:(n.st_dev,n.st_ino,n.st_size,n.st_mtime_ns,n.st_ctime_ns)
    assert len(raw)==before.st_size and signature(path.stat())==signature(before)
    return raw


def call(argv):return subprocess.check_output(argv,cwd=REPO,timeout=20)


def cpu():
    own=resource.getrusage(resource.RUSAGE_SELF);child=resource.getrusage(resource.RUSAGE_CHILDREN)
    return own.ru_utime+own.ru_stime+child.ru_utime+child.ru_stime


def io():
    return int(dict(line.split(': ',1) for line in Path('/proc/self/io').read_text().splitlines())['rchar'])


def common_price(*,assembly,placement,user_cpu_seconds,user_wall_seconds):
    """Conservative caps, not a sample, actual duration or admission grant."""
    for value in (assembly,placement):
        assert type(value) is dict and all(type(value.get(k)) is int and value[k]>0
            for k in ('cpu_millis','wall_millis'))
    assert type(user_cpu_seconds) is int and type(user_wall_seconds) is int
    assert 0<user_cpu_seconds<=user_wall_seconds
    result=dict(cpu_millis=2*(assembly['cpu_millis']+placement['cpu_millis']+6*user_cpu_seconds*1000),
        wall_millis=2*(assembly['wall_millis']+placement['wall_millis']+6*user_wall_seconds*1000),
        required_user_units=6,safety_margin=2,actual_duration_claim=False,admission_granted=False)
    return result


def run():
    resource.setrlimit(resource.RLIMIT_CPU,(180,190));signal.alarm(600)
    assert os.getuid()==os.geteuid()==1000 and Path.cwd().resolve()==REPO
    assert os.environ.get('PRIMUS_HMD_F4_CONTEXT')=='F4RM_20261119_STAGE2'
    own=Path(__file__).resolve();relative=str(own.relative_to(REPO))
    assert call(['git','show','HEAD:'+relative])==read(own,65536)
    source=ROOT/'native-12-2g/source.zip';raw=read(source,4*MIB);assert digest(raw)==ZIP
    assert read(ROOT/'native-13-1g/source.zip',4*MIB)==raw
    # Pin the original source before ANY project import, not an editable tree.
    sys.path.insert(0,str(source))
    from collectors.okx.venue_journal import encoded
    from tools.okx_overnight.authority import exclusive_json
    from tools.okx_overnight import f4rm_authority as rm,f4rm_rotation as rotation
    from tools.okx_overnight import f4_production18 as packet
    from tools.okx_overnight import f4_production18_protocol as protocol
    from tools.okx_overnight import f4_production18_bounds as bounds
    from tools.okx_overnight import f_finish_f4_consumer as consumer
    from tools.okx_overnight import f_finish_f4_cycle as cycle
    from tools.okx_overnight.n02_tests import normal_slot
    assert all(module.__file__.startswith(str(source)+'/') for module in (rm,rotation,packet,bounds,consumer,cycle))
    packet.authority();normal_slot()
    for name,memory in (('native-12-2g',2),('native-13-1g',1)):
        folder=ROOT/name;config=json.loads(read(folder/'config.json',4*MIB))
        result=json.loads(read(folder/'result.json',4*MIB));report=result['report']
        assert result['status']=='PASS' and result['failure'] is None
        assert config['source_zip_sha256']==report['source_zip_sha256']==ZIP
        assert report['expected_test_ids_sha256']==config['params']['expected_test_ids_sha256']==IDS
        assert report['tests_run']==config['params']['expected_tests']==744
        assert config['memory_gib']==memory
        native=json.loads(call(['sudo','-n','docker','inspect',result['container_id']]))[0]
        assert native['Id']==result['container_id'] and native['Image']==protocol.IMAGE
        assert native['State']['Status']=='exited' and native['State']['Pid']==0
        assert native['State']['ExitCode']==0 and not native['State']['OOMKilled'] and native['RestartCount']==0
        assert native['HostConfig']['NetworkMode']=='none' and native['HostConfig']['Memory']==memory*GIB
        assert native['HostConfig']['MemorySwap']==memory*GIB and native['HostConfig']['ReadonlyRootfs']
        assert native['HostConfig']['NanoCpus']==10**9 and native['HostConfig']['PidsLimit']==128
    manifest=read(STORAGE/'_primus_metadata/release_manifest.json',4*MIB)
    assert digest(manifest)==rm.MANIFEST
    folder=ROOT/'bounded-mode-measurement';assert not folder.exists();folder.mkdir(mode=0o700)
    started=time.monotonic();before_io=io();logical=decode=0;phases={}
    def guard():
        reads=max(logical,io()-before_io)+decode+128*MIB
        assert cpu()<175 and reads<4*GIB and time.monotonic()-started<570
    def charge(kind,size):
        nonlocal logical,decode
        assert type(size) is int and size>=0
        if kind=='read_bytes':logical+=size
        elif kind=='decode_bytes':decode+=size
        else:assert kind=='output_bytes' and size<=8*MIB
        guard()
    exclusive_json(folder/'intent.json',dict(schema='HMD_F4RM_ONE_BOUNDED_MODE_MEASUREMENT_V1',
        source_zip_sha256=ZIP,ordered_test_ids_sha256=IDS,manifest_sha256=rm.MANIFEST,
        cpu_hard_seconds=190,read_decode_cap_bytes=4*GIB,output_cap_bytes=8*MIB,
        native_profiles=[12,13],epoch_ms=int(time.time()*1000),provider_requests=0))
    failure=None
    try:
        for mode in ('venue','eth-rest'):
            guard();phase_cpu=cpu();phase_io=io();phase_start=time.monotonic()
            plan,proof,_,_=cycle.freeze(STORAGE,now_ms=int(time.time()*1000),guard=guard,charge=charge,
                emit=lambda value:None,manifest_sha256=rm.MANIFEST,ongoing_mode=mode,
                rotation_state=rotation.empty())
            for name,value in (('request-plan',plan),('proof',proof)):
                assert len(encoded(value))<=2*MIB
                exclusive_json(folder/(mode+'-'+name+'.json'),value)
            phases[mode]=dict(cpu_seconds=cpu()-phase_cpu,wall_seconds=time.monotonic()-phase_start,
                rchar_bytes=io()-phase_io,selected_tasks=len(proof['rotation']['selected']),
                deferred_tasks=len(proof['rotation']['deferred']),
                physical_venue_tails=0 if proof['venues'] is None else proof['venues']['physical_sdk_tails'],
                venue_windows=len(plan['venue_windows']),core_windows=len(plan['core_windows']),
                native_windows=len(plan['native_windows']),provider_requests=0,
                selection_is_not_coverage_or_publication=True)
    except Exception as exc:
        failure=dict(type=type(exc).__name__,reason=str(exc)[:300])
    # These are UNCHANGED enforced UPPER bounds, NOT durations observed here.
    # Nonempty bounded CAS still retains the full immutable inventory and
    # all SIX queries in all THREE environments pre/post. No hashes are waived.
    common=dict(assembly=dict(bounds.CAPS['assembly']),placement=dict(bounds.CAPS['placement']),
        actual_user_units=6,user_cpu_seconds=consumer.CPU,user_wall_seconds=consumer.WALL)
    price=common_price(assembly=common['assembly'],placement=common['placement'],
        user_cpu_seconds=consumer.CPU,user_wall_seconds=consumer.WALL)
    result=dict(schema='HMD_F4RM_BOUNDED_PLAN_AND_UNCHANGED_PUBLICATION_COST_V1',
        status='STOP_MODE_PUBLICATION_COST_NOT_QUALIFIED',failure=failure,source_zip_sha256=ZIP,
        manifest_sha256=rm.MANIFEST,phases=phases,unchanged_common_caps=common,
        conservative_2x_common_publication_cpu_millis=price['cpu_millis'],
        conservative_2x_common_publication_wall_millis=price['wall_millis'],
        rest_venue_original_wall_millis=900000,these_are_upper_bounds_not_observed_durations=True,
        full_mode_price_qualified=False,archive_idle_independently_qualified=False,
        daily_complete_ranking_finalizer_qualified=False,
        measured_cpu_seconds=cpu(),measured_rchar_bytes=io()-before_io,
        measured_read_decode_bytes=max(logical,io()-before_io)+decode+128*MIB,
        peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        provider_requests=0,new_market_reservation=False,manifest_changed=False,
        environments_changed=False,timer_installed=False,updater_commissioned=False)
    assert digest(read(STORAGE/'_primus_metadata/release_manifest.json',4*MIB))==rm.MANIFEST
    guard();exclusive_json(folder/'result.json',result)
    assert sum(p.stat().st_size for p in folder.iterdir())<=8*MIB
    print(json.dumps(result,sort_keys=True));return 0


if __name__=='__main__':sys.exit(run())
