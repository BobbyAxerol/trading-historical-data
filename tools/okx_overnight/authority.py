"""One activation and finite caps for Bobby's approved 13Nov2026 packet N."""
import hashlib
import math
import os
from pathlib import Path

from collectors.okx.history_ingest import encoded
from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import sync_dir

REPO=Path('/srv/primus/src/historical-market-data')
RUNTIME=Path('/srv/primus/historical-market-data')
RUN=RUNTIME/'state/okx_historical/phase_n_overnight/20261113-N-v1'
PACKET='OKX_OVERNIGHT_AUTONOMY_PACKET_20261113.md'
PACKET_SHA='9e36d3da1a7593b001f8a8e259a193a074c0ab1dcdd5c392c057cc8f785ee0dd'
APPROVAL='Duyệt toàn bộ gói N và bắt đầu goal; tự thực hiện trong phạm vi, quota và điều kiện dừng đã ghi.'
ACTIVATED=1794533073  # Actual goal start; never renewed at worker launch.
DEADLINE=1794582000  # 22:00 Asia/Saigon13Nov2026.
GIB=1024**3
CAPS={
 'N01':dict(cpus=2,memory_bytes=2*GIB,wall_seconds=28800,cpu_seconds=60000,output_bytes=48*GIB,read_bytes=64*GIB,max_starts=2),
 'N02':dict(cpus=2,memory_bytes=4*GIB,wall_seconds=10800,cpu_seconds=15000,output_bytes=24*GIB,temp_bytes=64*GIB,read_bytes=256*GIB,max_starts=2),
 'N03':dict(cpus=1,memory_bytes=2*GIB,wall_seconds=1800,cpu_seconds=1800,output_bytes=512*1024**2,read_bytes=128*GIB,max_starts=2),
 'N04':dict(cpus=1,memory_bytes=2*GIB,wall_seconds=2700,cpu_seconds=1800,output_bytes=GIB,temp_bytes=GIB,read_bytes=16*GIB,max_starts=2),
 'N05':dict(cpus=2,memory_bytes=4*GIB,wall_seconds=5400,cpu_seconds=7200,output_bytes=24*GIB,read_bytes=64*GIB,max_starts=2),
}


def activation_document(*,inputs,now):
    require(type(now) in (int,float) and math.isfinite(now)
        and ACTIVATED<=now<DEADLINE-60,'N_ACTIVATION_EXPIRED')
    return dict(schema='hmd-okx-overnight-n-activation-v1',status='OWNER_APPROVED_ACTIVE',
        owner_approval=APPROVAL,proposal_sha256=PACKET_SHA,proposal_commit='a9ddfde',
        goal_thread_id='019ff976-bef9-7382-b1a7-9181e9354e14',activation_epoch=ACTIVATED,
        deadline_epoch=min(ACTIVATED+14*3600,DEADLINE),inputs=inputs,phase_caps=CAPS,
        phase_order=list(CAPS),phase_clock_started={'N01':ACTIVATED},old_budgets_reset=False,
        raw_deleted=0,max_test_exceptions=4,test_exception_total_cpu_seconds=960,
        finite_cpu_ceiling_including_history=85800,finite_plus_ongoing_window_cpu_ceiling=101800,
        volume_reserved_new_bytes=208*GIB,root_new_bytes_cap=256*1024**2)


def validate_activation(doc,*,now):
    require(doc==activation_document(inputs=doc['inputs'],now=now),'N_ACTIVATION_AUTHORITY')
    return doc['deadline_epoch']


def exclusive_bytes(path,raw):
    path=Path(path)
    require(path.resolve()==path and not path.is_symlink(),'N_SAFE_EXCLUSIVE_PATH')
    with path.open('xb') as stream:
        stream.write(raw);stream.flush();os.fsync(stream.fileno())
    sync_dir(path.parent)


def exclusive_json(path,doc):exclusive_bytes(path,encoded(doc))


def manifest_projection(old,current):
    """Only delegated Binance audit/updated_at read-pin changes are admitted."""
    import copy
    first,second=copy.deepcopy(old),copy.deepcopy(current)
    for item in (first,second):
        item.pop('updated_at',None)
        matches=[d for d in item['datasets'] if d['dataset_id']=='binance_daily_matrix']
        require(len(matches)==1,'N_MANIFEST_BINANCE_ENTRY')
        matches[0].pop('audit_sha256',None)
    require(first==second,'N_MANIFEST_DIFF_OUTSIDE_DELEGATION')
    return dict(status='ONLY_BINANCE_DAILY_AUDIT_AND_UPDATED_AT',
        old_audit_sha256=next(d['audit_sha256'] for d in old['datasets'] if d['dataset_id']=='binance_daily_matrix'),
        current_audit_sha256=next(d['audit_sha256'] for d in current['datasets'] if d['dataset_id']=='binance_daily_matrix'))


def host_admission(*,bulk,local,headroom=True):
    available=int(Path('/proc/meminfo').read_text().split('MemAvailable:')[1].split()[0])*1024
    require(available>=(8 if headroom else 4)*GIB,'N_HOST_MEMORY_FLOOR')
    facts={'mem_available_bytes':available}
    for label,path,reserve in (('bulk',Path(bulk),(305+208 if headroom else 305)*GIB),('local',Path(local),105*GIB)):
        stat=os.statvfs(path);free=stat.f_bavail*stat.f_frsize
        require(free>=reserve and stat.f_favail>=100000,'N_DISK_INODE_FLOOR')
        facts[label]=dict(available_bytes=free,reserve_bytes=reserve,free_inodes=stat.f_favail)
    return facts
