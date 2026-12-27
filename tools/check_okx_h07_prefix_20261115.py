"""ONE finite source-candidate diagnostic, not a public reader qualification.

Normal primus-build slot; original published two-day metadata/six index bars.
No option-book payload, provider calls, wheel build/install, manifest or timer.
Source must be committed first. A failed consumed diagnostic is not retried.
"""
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import resource
import signal
import socket
import subprocess
import sys
import time

REPO=Path('/srv/primus/src/historical-market-data')
RUNTIME=Path('/srv/primus/historical-market-data')
ROOT=RUNTIME/'storage'
RUN=RUNTIME/'state/okx_historical/phase_h07_selection/20261115-prefix-diagnostic-v1'
DEADLINE=1794711600  #15Nov03:00UTC, includes preparation; never renewed.
MANIFEST='754bb1421bd7b48b7f0c3a67a688ad4db94cba66fd06659f6296485108cf7284'
BOOK='30819a5c6fd804f67a12421fa6d0db2b7750693086d7f24c00351c48069ced84'
REFERENCE='fa3b8ad3b99de98fbdeddaac7543848f72a504867daf6596875c5f19631aea3e'
CAPS=dict(cpu_seconds=180,read_bytes=1024**3,output_bytes=8*1024**2,wall_seconds=180)
PREP_CPU=60
PREP_READ=256*1024**2


def require(value,reason):
    if not value: raise RuntimeError('H07_D2_'+reason)


def sha(path): return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def main():
    require(os.getuid()==1000 and Path.cwd().resolve()==REPO and not RUN.exists(),
            'ONE_SOURCE_DIAGNOSTIC_NOT_RETRY')
    require(time.time()<DEADLINE-CAPS['wall_seconds']-30,'FIXED_PREP_INCLUSIVE_ADMISSION')
    os.sched_setaffinity(0,{min(os.sched_getaffinity(0))})
    resource.setrlimit(resource.RLIMIT_AS,(1024**3,)*2)
    resource.setrlimit(resource.RLIMIT_CPU,(110,120))
    signal.alarm(CAPS['wall_seconds'])
    sys.path.insert(0,str(REPO))
    from tools.okx_overnight.n02_tests import normal_slot
    normal_slot()
    require(sha(ROOT/'_primus_metadata/release_manifest.json')==MANIFEST,'EXACT_CURRENT_MANIFEST')
    # Every imported project source must equal its committed Git object.
    from collectors.okx.native_presence_acceptance import (
        NativePresenceOracle,DAY,MINUTE,audit_released_presence_day,stamp)
    from collectors.okx.numeric_archive import atomic_json
    from loaders.okx_options import HistoricalOptionChain
    from loaders.okx_history import OkxMarketHistory
    from loaders.okx_derivative_books import derivative_identity
    from decimal import Decimal
    sources={}
    for module in tuple(sys.modules.values()):
        path=Path(getattr(module,'__file__','') or '/').resolve()
        if not path.is_relative_to(REPO) or path.suffix!='.py': continue
        relative=str(path.relative_to(REPO))
        body=subprocess.check_output(['git','show','HEAD:'+relative],timeout=10)
        require(body==path.read_bytes(),'COMMITTED_SOURCE:'+relative)
        sources[relative]=hashlib.sha256(body).hexdigest()
    self_path=Path(__file__).resolve()
    require(subprocess.check_output(['git','show','HEAD:'+str(self_path.relative_to(REPO))],timeout=10)
            ==self_path.read_bytes(),'COMMITTED_DIAGNOSTIC')
    os.umask(0o027); RUN.mkdir(parents=True)
    registration=dict(packet='H07-D2-20261115',source_commit=subprocess.check_output(
        ['git','rev-parse','HEAD'],text=True,timeout=10).strip(),source_sha256=sources,
        diagnostic_sha256=sha(self_path),manifest_sha256=MANIFEST,book_sha256=BOOK,
        reference_sha256=REFERENCE,caps=CAPS,prep_cpu_debit=PREP_CPU,
        prep_read_debit=PREP_READ,hard_deadline_epoch=DEADLINE,max_starts=1,retries=0,
        consumer_released=False,book_payload_bytes=0)
    atomic_json(RUN/'registration.json',registration)
    started=time.monotonic(); failure=None; result=None
    def io(): return dict(line.split(':',1) for line in Path('/proc/self/io').read_text().splitlines())
    def guard():
        require(time.time()<DEADLINE-10 and time.monotonic()-started<CAPS['wall_seconds']-10,
                'ORIGINAL_WALL_FINALIZATION_RESERVE')
        require(time.process_time()+PREP_CPU<CAPS['cpu_seconds']-10,'ALL_CPU_RESERVE')
        require(int(io()['rchar'])+PREP_READ<CAPS['read_bytes'],'ALL_PROCESS_READ_CAP')
        require(sha(ROOT/'_primus_metadata/release_manifest.json')==MANIFEST,'MANIFEST_DRIFT')
    def audit(event,args):
        if event.startswith(('socket.connect','socket.bind','socket.getaddrinfo')):
            raise RuntimeError('H07_D2_NO_NETWORK')
        if event=='open':
            path=args[0]
            if not isinstance(path,(str,bytes,os.PathLike)): return
            path=Path(os.fsdecode(path)).absolute(); mode=args[1]; flags=args[2]
            writing=(isinstance(mode,str) and any(c in mode for c in 'wax+')) or bool(
                isinstance(flags,int) and flags&(os.O_WRONLY|os.O_RDWR|os.O_CREAT|os.O_TRUNC|os.O_APPEND))
            require(not writing or path.parent==RUN,'NO_EXTERNAL_WRITE')
            require(path.suffix!='.parquet' or path.is_relative_to(ROOT/'crypto/okx/core_history'),
                    'NO_OPTION_BOOK_PAYLOAD')
    sys.addaudithook(audit)
    def denied(*args,**kwargs): raise RuntimeError('H07_D2_NO_SOCKET_CONNECT')
    socket.socket.connect=socket.socket.connect_ex=socket.create_connection=denied
    try:
        oracle=NativePresenceOracle(reference_pin=REFERENCE,book_pin=BOOK,guard=guard)
        first=1791158400000; at=first+DAY
        audit_released_presence_day(ROOT,oracle=oracle,start_ms=first,end_ms=first+6*MINUTE,
            reference_pin=REFERENCE,book_pin=BOOK,guard=guard,compare=False)
        result=audit_released_presence_day(ROOT,oracle=oracle,start_ms=at,end_ms=at+6*MINUTE,
            reference_pin=REFERENCE,book_pin=BOOK,guard=guard)
        market=OkxMarketHistory(storage_root=ROOT)
        reference=market.index_asof(instrument='ETH-USD',as_of=stamp(at),snapshot_id=REFERENCE,
                                   max_reference_age_ms=60001)
        price=Decimal(reference['price']); held=None
        for name,state in sorted(oracle.members.items()):
            identity=derivative_identity(name)
            if (state['first_observed_ms']<=at and identity['nominal_expiry_ms']>=at+MINUTE
                    and not Decimal('.8')*price<=Decimal(identity['strike'])<=Decimal('1.2')*price):
                try: expected=oracle.held_preflight(instrument=name,start_ms=at,end_ms=at+MINUTE)
                except ValueError: continue
                if expected['bootstrap_preroll_days']==1: held=name; break
        require(held is not None,'REAL_PAST_SEED_OUTSIDE_CORRIDOR_REQUIRED')
        guard(); selection=HistoricalOptionChain(storage_root=ROOT).select_asof(venue='OKX',underlying='ETH',
            settlement_scope='coin',as_of=stamp(at),held_instruments=[held],hold_end=stamp(at+MINUTE),
            reference_snapshot_id=REFERENCE,book_snapshot_id=BOOK,check_val=True)
        proof=selection['held_coverage'][held]
        require(proof['source_days']==expected['source_days']==1
                and proof['bootstrap_preroll_days']==expected['bootstrap_preroll_days']==1
                and proof['payload_rehashed'] is proof['quote_freshness_through_interval_proven'] is False,
                'INDEPENDENT_HELD_PREFLIGHT_MATCH_NOT_FRESH_QUOTES')
        row=next(r for r in selection['instruments'] if r['instrument']==held)
        require(row['held_pin'] is True and row['entry_eligible'] is False,'NO_FORCED_CLOSE_ON_CORRIDOR_EXIT')
        result.update(held_instrument=held,held_expected=expected,held_actual=proof)
        guard()
    except BaseException as exc:
        failure=dict(type=type(exc).__name__,reason=str(exc)[:512])
    receipt=dict(status='SOURCE_CANDIDATE_TWO_DAY_PREFIX_PASS_NOT_RELEASE' if failure is None else
        'SOURCE_CANDIDATE_STOP_RETAINED_NO_RETRY',failure=failure,result=result,
        elapsed_wall_seconds=time.monotonic()-started,cpu_seconds_charged=time.process_time()+PREP_CPU,
        read_bytes_charged=int(io()['rchar'])+PREP_READ,process_peak_rss_kib=resource.getrusage(
            resource.RUSAGE_SELF).ru_maxrss,network_requests=0,book_payload_bytes=0,
        kernel_network_isolation_proven=False,actual_user_acl_proven=False,
        full_h07_accepted=False,consumer_released=False,raw_deleted=0)
    encoded=json.dumps(receipt,sort_keys=True,separators=(',',':')).encode()
    require(len(encoded)<CAPS['output_bytes']-1024**2,'REPORT_OUTPUT_CAP')
    atomic_json(RUN/'result.json',receipt)
    print(encoded.decode())
    return int(failure is not None)


if __name__=='__main__': raise SystemExit(main())
