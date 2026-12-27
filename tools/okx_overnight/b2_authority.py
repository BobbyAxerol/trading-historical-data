"""ONE B2 approval: consumed B1 retained, no downstream clock renewal."""
import json
import math
from decimal import Decimal
from pathlib import Path

from collectors.okx.nonbook_t1 import INVENTORY, require
from collectors.okx.numeric_archive import sha
from tools.okx_overnight import b1_authority as old

GIB=old.GIB
APPROVAL='PRIMUS_HMD_N01_B2_20261113_APPROVED'
PROPOSAL='8beeb657a60b7de3b3a616b5b0bb736401e57469920e2a640a0edbf14d27f9c6'
LATEST=old.LATEST
CPU_DEBIT=33400
READ_DEBIT=65*GIB
OUTPUT_DEBIT=19261771776
ORIGINAL=old.ORIGINAL
BOOT=old.BOOT
MANIFEST=old.MANIFEST
IDENTITY_SHA=old.IDENTITY_SHA
T1_PINS=old.T1_PINS
OLD_CID='1623d4176976ac06d612e088699fcd3ae46202900be5d43efcd91bc84e08ce8b'
B1_PINS={
    'n01-b1-failure.json':'4111d15ac098cfe77937da0bfddf128b28bda01033e3124dbee8337464701dc6',
    'n01-b1-source.zip':'189ba6e63bf79ffa13ad15c9c199e4776a5b45a7119a91df1f6e4a6d9fc256c2',
    'n01-b1-prefix-review.json':'c0380fe6bca8f98c942727c8d228670dd6defebdf301fa35b28358ff47b25052',
    'n01-b1-registration.json':'dd63fd524ee19f11fbfd2866a091d4331ac40f1318b147e7fafacaea29c8feea',
    'n01-b1-old-terminal.json':'7b52b193c43c52fde322e43c674b016744f83973f2d2068025bd6c1219234864'}


def amendment(activation, *, cpu_debit=CPU_DEBIT, read_debit=READ_DEBIT):
    require(type(activation) in (int,float) and math.isfinite(activation)
        and 1794571200 <= activation <= LATEST-900,'B2_ADMISSION_WINDOW')
    require(type(cpu_debit) is int and CPU_DEBIT <= cpu_debit < 59940
        and type(read_debit) is int and READ_DEBIT <= read_debit < 128*GIB,'B2_NO_DEBIT_RESET')
    return dict(schema='t1-n01-b2-batch-amendment-v1',status='OWNER_APPROVED_ONE_B2',
        proposal_sha256=PROPOSAL,activation_epoch=activation,deadline_epoch=min(activation+14400,LATEST),
        latest_epoch=LATEST,original_deadline_epoch=1794468479.2531164,
        original_registration_sha256=ORIGINAL,inventory_sha256=INVENTORY,
        terminal_pins=B1_PINS,input_pins=T1_PINS,prior_cpu_seconds_charged=cpu_debit,
        prior_read_bytes_charged=read_debit,prior_output_bytes_charged=OUTPUT_DEBIT,
        total_cpu_seconds=60000,total_read_bytes=128*GIB,total_output_bytes=48*GIB,
        total_get=600,total_response_bytes=2*GIB,total_rest_crosschecks=24,
        cpu_count=2,memory_bytes=2*GIB,swap_bytes=0,max_starts=1,
        per_file_ledger_bytes=GIB,per_file_output_bytes=4*GIB,
        pilot_wall_seconds=1800,pilot_cpu_seconds=1800,pilot_read_bytes=8*GIB,
        pilot_output_bytes=4*GIB,pilot_rchar_expansion_factor=8,pilot_rchar_allowance_bytes=256*1024**2,
        old_budgets_reset=False,publication_allowed=False,raw_deleted=0,extends_other_n_phases=False)


def validate_amendment(original_deadline,document,*,packet_sha256,inventory_sha256,now):
    expected=amendment(document['activation_epoch'],cpu_debit=document['prior_cpu_seconds_charged'],
        read_debit=document['prior_read_bytes_charged'])
    require(document==expected and original_deadline==expected['original_deadline_epoch']
        and packet_sha256==ORIGINAL and inventory_sha256==INVENTORY
        and type(now) in (int,float) and math.isfinite(now)
        and expected['activation_epoch']<=now<expected['deadline_epoch']-60,'B2_AMENDMENT_AUTHORITY')
    return expected['deadline_epoch']


def review_terminal(root,run,docker,*,image):
    root,run=Path(root),Path(run)
    for name,pin in B1_PINS.items():
        p=run/name
        require(p.resolve()==p and p.is_file() and p.stat().st_size<=4*1024**2
            and sha(p)==pin,'B2_B1_PIN:'+name)
    require(sha(root/'n01-b1-checkpoint.json')==
        '5028b32e5e47d6d5ba3a0a04db06e85d5958132721ff60a15d636bbbc563267f','B2_B1_CHECKPOINT')
    chain=old.review_terminal(root,run,json.loads((run/'n01-b1-old-terminal.json').read_bytes()),image=image)
    state,host=docker['State'],docker['HostConfig']
    require(docker['Id']==OLD_CID and docker['Image']==image and docker['RestartCount']==0
        and state['Status']=='exited' and state['ExitCode']==1
        and not any(state[k] for k in ('Running','OOMKilled','Dead','Paused','Restarting','Error'))
        and host['NanoCpus']==2*10**9 and host['Memory']==host['MemorySwap']==2*GIB
        and host['PidsLimit']==128 and host['ReadonlyRootfs'] and host['RestartPolicy']['Name']=='no'
        and docker['Config']['User']=='1000:1000','B2_EXACT_SETTLED_B1')
    fail=json.loads((run/'n01-b1-failure.json').read_bytes())
    require(fail['reason']=='B1_ALL_READ_RESERVE' and fail['completed_files']==183
        and fail['total_cpu_seconds_charged']==32398.434111
        and fail['raw_deleted']==0 and fail['consumer_released'] is False,'B2_SETTLED_COST')
    return dict(status='B2_EXACT183_TERMINAL_METADATA_NOT_PAYLOAD_ACCEPTANCE',chain=chain,
        terminal_pins=B1_PINS,old_container_id=OLD_CID,completed_files=183,
        http_attempts_charged=192,response_bytes_charged=687610927,rest_crosschecks_charged=8)


def fence(*,now,amended,cpu,reads,output):
    require(all(type(v) in (int,float) and math.isfinite(v) and v>=0
        for v in (now,cpu,reads,output)),'B2_FINITE_ACCOUNTING')
    require(now<amended['deadline_epoch']-60,'B2_WALL_RESERVE')
    require(cpu<59940,'B2_CPU_RESERVE')
    require(reads<128*GIB-128*1024**2,'B2_ALL_READ_RESERVE')
    require(output<48*GIB-64*1024**2,'B2_ALL_OUTPUT_RESERVE')


def pilot_fence(before,after):
    for key,cap in dict(wall=1800,cpu=1800,reads=8*GIB,output=4*GIB).items():
        value=after[key]-before[key]
        require(type(value) in (int,float) and math.isfinite(value) and 0<=value<cap,'B2_PILOT_CAP:'+key)


def fit_remaining(plan,order,report,before,after,network,amended):
    """Conservative catalogue-scaled estimate, NEVER a complete-market proof."""
    items={f['logical_file_key']:f for f in plan['files']}
    sizes=[Decimal(str(items[k]['estimated_size_mb'])) for k in order[184:]]
    require(len(sizes)==64 and all(v.is_finite() and v>0 for v in sizes),'B2_FIT_POSITIVE_ESTIMATES')
    # OKX catalogue MB is MiB; 2x observed pilot cost per compressed byte.
    ratio=float(sum(sizes)*Decimal(1024**2)/Decimal(report['raw_bytes']))*2
    require(math.isfinite(ratio) and ratio>0,'B2_FIT_FINITE_RATIO')
    projected={k:max(0,after[k]-before[k])*ratio for k in ('wall','cpu','reads','output')}
    require(after['now']+projected['wall']+120<amended['deadline_epoch']
        and after['cpu']+projected['cpu']+120<60000
        and after['reads']+projected['reads']+256*1024**2<128*GIB
        and after['output']+projected['output']+128*1024**2<48*GIB,'B2_REMAINING_FIT_REFUSED')
    require(network['http_attempts']+64<=600 and
        network['response_charged_bytes']+int(sum(sizes)*Decimal(1024**2)*2)<2*GIB,'B2_NETWORK_FIT_REFUSED')
    return dict(status='ESTIMATED_REMAINING64_FIT_NOT_COVERAGE_PROOF',cost_scale=ratio,
        projected_increment=projected,remaining_files=64,uncertainty_factor=2,
        actual_caps_always_override_estimate=True)
