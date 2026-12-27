"""Frozen finite V03 worker: independent quota, private candidates, no release."""
from contextlib import ExitStack
from dataclasses import asdict
import datetime as dt
import fcntl
import hashlib
import json
import os
from pathlib import Path
import resource
import signal
import time
import zipfile

from collectors.okx.catalog import decode_catalog,safe_download_url
from collectors.okx.client import decode_envelope
from collectors.okx.core30 import monitor_health
from collectors.okx.history_ingest import exclusive_file
from collectors.okx.numeric_archive import atomic_json,sha
from collectors.okx.venue_bars import crypto_registry_scope,require
from collectors.okx.venue_journal import encoded
from collectors.okx.venue_minute_capture import CaptureLimits,convert_archive,_zip_directory
from collectors.okx.venue_minute_plan import CORE5,capture_catalog_requests,plan_backfill
from collectors.okx.venue_minute_transport import BudgetedTransport
from collectors.okx.venue_v03_packet import (BOOT,CAPS,END_MS,GIB,IDENTITY_SHA,
    MANIFEST,MIB,PREP_DEBIT,PREP_READ_DEBIT,START_MS,check_budget,overlap_compare)
from tools.okx_overnight.a1_meter import own_cgroup,process_io,allocation

ROOT=Path('/output')


def public_instruments(transport,quarantined):
    selected=[];refs={}
    for kind in ('SWAP','SPOT','FUTURES'):
        raw,observed=transport.json('/api/v5/public/instruments',{'instType':kind})
        refs[kind]=dict(sha256=hashlib.sha256(raw).hexdigest(),observed_ms=observed)
        candidates=crypto_registry_scope(decode_envelope(raw),inst_type=kind)['instruments']
        selected.extend(item for item in candidates if item.inst_id not in quarantined and
            (item.inst_id in CORE5 or kind=='SPOT' and item.inst_id in {'BTC-USDT','ETH-USDT'}
            or kind=='FUTURES' and item.base in {'BTC','ETH'}))
    require(set(CORE5)<={item.inst_id for item in selected},'V03_CORE5_REGISTRY_MISSING')
    atomic_json(ROOT/'inventory.json',dict(instruments=[asdict(item) for item in selected],source=refs,
        current_registry_only=True,historical_pit_proved=False,expired_identity_coverage_complete=False,
        unresolved_r2_listing_conflicts=sorted(quarantined)))
    return selected


def source_catalog(transport,instruments):
    requests=capture_catalog_requests(instruments,start_ms=START_MS,end_ms=END_MS)
    documents=[];locators={}
    for request in requests:
        raw,observed=transport.json(request['path'],request['params'])
        data=decode_envelope(raw);decoded=decode_catalog(data,request['params'])
        document=dict(request=request,raw=data,result=decoded,observed_ms=observed,
            source_sha256=hashlib.sha256(raw).hexdigest())
        documents.append(document)
        urls={}
        for outer in data:
            for group in outer['details']:
                for entry in group['groupDetails']:
                    safe_download_url(entry['url'])
                    require(entry['filename'] not in urls or urls[entry['filename']]==entry['url'],
                            'V03_AMBIGUOUS_CATALOG_FILENAME')
                    urls[entry['filename']]=entry['url']
        for item in decoded['files']:
            url=urls[item['filename']]
            require(safe_download_url(url)==item['url_redacted'],'V03_CATALOG_URL_BINDING')
            key=item['logical_file_key']
            require(key not in locators or locators[key]==url,'V03_CATALOG_LOCATOR_CONFLICT')
            locators[key]=url
    # URLs themselves remain only in the retained bounded provider responses.
    atomic_json(ROOT/'catalogue.json',json.loads(encoded(documents)))
    return documents,locators


def run():
    os.umask(0o027);reg=json.loads((ROOT/'registration.json').read_bytes())
    require(reg['caps']==CAPS and reg['prep_cpu_debit']==PREP_DEBIT,'V03_APPROVAL_CAP_DRIFT')
    require(sha(ROOT/'source.zip')==reg['source_zip_sha256'] and not (ROOT/'started.json').exists(),
            'V03_ONE_USE_FROZEN_SOURCE')
    deadline=reg['deadline_epoch'];runtime_cpu=CAPS['cpu_seconds']-PREP_DEBIT
    resource.setrlimit(resource.RLIMIT_CPU,(runtime_cpu-5,runtime_cpu))
    resource.setrlimit(resource.RLIMIT_FSIZE,(2*GIB,2*GIB))
    def stop(sig,*_):raise TimeoutError('V03_SIGNAL_OR_DEADLINE:'+str(sig))
    for sig in (signal.SIGALRM,signal.SIGTERM,signal.SIGXCPU):signal.signal(sig,stop)
    signal.alarm(max(1,int(deadline-time.time())))
    cgroup=own_cgroup();last=0;read_base=process_io()['rchar'];decoded=0
    transport=None;failure=None;complete=0;rows=0;last_progress={};reservation=0;plan=None
    def cpu():
        kernel=int(dict(line.split() for line in (cgroup/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
        return PREP_DEBIT+max(kernel,time.process_time())
    def guard():
        nonlocal last
        require(time.time()<deadline-20 and time.process_time()<runtime_cpu-10,'V03_CPU_WALL_FAST_GUARD')
        if time.monotonic()-last<1:return
        last=time.monotonic()
        usage=allocation(ROOT);reads=PREP_READ_DEBIT+decoded+max(0,process_io()['rchar']-read_base)
        check_budget(now=time.time(),deadline=deadline,cpu=cpu(),reads=reads,
            output=max(usage['logical_bytes'],usage['allocated_bytes'])+32*MIB+reservation)
        require(sha('/identity.json')==IDENTITY_SHA and sha('/policy.json')==reg['policy_sha256']
            and sha('/canonical/release_manifest.json')==MANIFEST
            and Path('/proc/sys/kernel/random/boot_id').read_text().strip()==BOOT
            and ROOT.stat().st_dev==reg['output_device'],'V03_AUTHORITY_MOUNT_BOOT')
        require(monitor_health(Path('/monitor/discord_monitor.json'),time.time())['healthy'],
                'V03_MONITOR_GATE')
        for path,floor in ((ROOT,305),(Path('/local-check'),105)):
            stat=os.statvfs(path)
            require(stat.f_bavail*stat.f_frsize>=floor*GIB and stat.f_favail>=100000,'V03_DISK_INODE_FLOOR')
        require(int(Path('/proc/meminfo').read_text().split('MemAvailable:')[1].split()[0])*1024>=4*GIB,
                'V03_HOST_MEMORY_FLOOR')
        atomic_json(ROOT/'heartbeat.json',dict(status='RUNNING_PRIVATE_V03_NO_RELEASE',at_epoch=time.time(),
            cpu_seconds_charged=cpu(),read_and_decoded_bytes=reads,all_output_bytes=max(usage['logical_bytes'],usage['allocated_bytes']),
            deadline_epoch=deadline,committed_files=complete,rows=rows))
    try:
        expected={'cpu.max':'200000 100000','memory.max':str(2*GIB),'memory.swap.max':'0','pids.max':'128'}
        require(all((cgroup/k).read_text().strip()==v for k,v in expected.items()),'V03_KERNEL_CAPS')
        with ExitStack() as stack:
            for i in range(5):
                handle=stack.enter_context(open('/lease'+str(i),'r+'));fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
            guard();exclusive_file(ROOT/'started.json',encoded(dict(at_epoch=time.time(),pid=os.getpid())))
            transport=BudgetedTransport(ROOT/'transport',guard)
            instruments=public_instruments(transport,set(reg['r2_settled']['quarantined_symbols']))
            documents,urls=source_catalog(transport,instruments)
            plan=plan_backfill(instruments,start_ms=START_MS,end_ms=END_MS,
                catalog_documents=documents,max_files=512)
            atomic_json(ROOT/'plan.json',plan)
            (ROOT/'candidates').mkdir();(ROOT/'checkpoints').mkdir()
            identities={item.inst_id:item for item in instruments}
            for ordinal,task in enumerate(plan['tasks']):
                guard();item=task['file'];key=item['logical_file_key']
                reservation=CAPS['archive_response_bytes'];last=0;guard()
                path,digest,observed=transport.archive(urls[key],key);reservation=0
                limits=CaptureLimits(group_rows=32768)
                # Reserve ALL declared expansion before decode. The converter
                # checks actual line bytes against the same bound and CRC/EOF.
                _zip_directory(path,limits)
                with zipfile.ZipFile(path) as archive:
                    expanded=sum(info.file_size for info in archive.infolist())
                require(expanded<=limits.expanded_bytes,'V03_PER_FILE_DECODE_RESERVATION')
                require(PREP_READ_DEBIT+decoded+expanded+max(0,process_io()['rchar']-read_base)+2*MIB<CAPS['read_bytes'],
                        'V03_GLOBAL_DECODE_RESERVATION')
                usage=allocation(ROOT)
                require(max(usage['logical_bytes'],usage['allocated_bytes'])+limits.output_bytes+32*MIB<=CAPS['output_bytes'],
                        'V03_PER_FILE_OUTPUT_RESERVATION')
                decoded+=expanded
                result=convert_archive(path,item,ROOT/'candidates'/key,instruments=instruments,
                    selections=task['selections'],observed_ms=observed,raw_sha256=digest,guard=guard,limits=limits)
                proofs=[];samples=result['overlap_samples']
                for symbol in sorted({sample['symbol'] for sample in samples}):
                    chosen=[sample for sample in samples if sample['symbol']==symbol]
                    after=max(int(sample['native_candle'][0]) for sample in chosen)+60000
                    raw,rest_observed=transport.json('/api/v5/market/history-candles',
                        dict(instId=symbol,bar='1m',limit='100',after=str(after)))
                    proof=overlap_compare(chosen,decode_envelope(raw),identities[symbol],
                        observed_ms=rest_observed,source_sha256=hashlib.sha256(raw).hexdigest())
                    proofs.append(dict(symbol=symbol,**proof))
                require({proof['symbol'] for proof in proofs}==set(result['selected_instruments']),
                        'V03_REQUIRED_REST_PROOF_FOR_EVERY_SELECTED_INSTRUMENT')
                checkpoint=dict(status='PRIVATE_FILE_CRC_READBACK_REST_VERIFIED_NOT_RELEASED',
                    ordinal=ordinal,logical_file_key=key,raw_sha256=digest,
                    result_sha256=sha(ROOT/'candidates'/key/'result.json'),proofs=proofs,
                    rows=result['counts']['selected_rows'],coverage=result['coverage'],
                    full_history_verified=False,consumer_released=False)
                exclusive_file(ROOT/'checkpoints'/f'{ordinal:04d}-{key}.json',encoded(checkpoint))
                complete+=1;rows+=checkpoint['rows'];last_progress=dict(at_epoch=time.time(),
                    committed_files=complete,planned_files=len(plan['tasks']),rows=rows,
                    last_symbol=item['scope'],last_archive=item['filename'],budget=transport.state)
                atomic_json(ROOT/'progress.json',last_progress)
            atomic_json(ROOT/'coverage.json',dict(status='FINITE_REQUESTED_ARCHIVE_WINDOW_CANDIDATES_ONLY',
                committed_files=complete,rows=rows,plan_sha256=plan['plan_sha256'],
                unresolved_intervals=plan['unresolved_intervals'],source_floor_not_proven=True,
                full_history_verified=False,consumer_released=False))
    except BaseException as exc:
        failure=dict(type=type(exc).__name__,message=str(exc)[:240])
    finally:
        signal.alarm(0)
        atomic_json(ROOT/'result.json',dict(status='STOPPED_RETAIN_ALL' if failure else 'FINITE_PRIVATE_CAPTURE_FINISHED',
            failure=failure,at_epoch=time.time(),committed_files=complete,rows=rows,cpu_seconds_charged=cpu(),
            deadline_epoch=deadline,budget=transport.state if transport else None,
            read_and_decoded_bytes=PREP_READ_DEBIT+decoded+max(0,process_io()['rchar']-read_base),
            planned_files=len(plan['tasks']) if plan else None,
            uncommitted_scheduled_tasks=[dict(logical_file_key=task['file']['logical_file_key'],
                selections=task['selections']) for task in plan['tasks'][complete:]] if plan else None,
            consumer_released=False,raw_deleted=0,permanent_updater=False))
    if failure:raise SystemExit(1)


if __name__=='__main__':run()
