"""Reconcile an already successful OLD cost probe, NEVER restart/relabel it.

The transient systemd unit was collected before the controller's final show.
Its defaults are NOT its execution profile. Join the actual in-process kernel
measurement to the independent manager's original invocation/clean exit/CPU.
Keep the original STOP terminal and full debit. This is not market admission.
"""
import hashlib
import json
import resource
import subprocess
import time
from pathlib import Path

from tools.okx_overnight import f4_shadow_recovery18 as correction
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json

START='7d4958e842da4a758f6c1cdc7b36dcc5'
STARTED='39f53479d3a045ac8e11786248231fbf'
STOP='7ad2d189f7e94e70a38c781354912448'
CPU='ae8f7b866b0347b9af31fe1c80b127c0'


def validate(config,report,terminal,records,*,boot,source_pin,now):
    """Content checks only; run() obtains the actual fixed-unit journal."""
    unit=config['unit']+'.service';kernel=report['kernel'];gib=1024**3
    assert report['status']=='PASS_OLD_COST_ONLY' and report['failure'] is None
    assert terminal['status']=='STOP_RETAINED' and terminal['failure']=='AssertionError()'
    assert terminal['original_budget']['pending']==0 and terminal['market_starts']==0
    assert source_pin==config['source_zip_sha256']==report['source_zip_sha256']==kernel['source_zip_sha256']
    assert report['manifest_sha256']==config['params']['manifest_sha256']
    assert kernel['uid']==kernel['euid']==1000 and kernel['interfaces']==['lo']
    assert kernel['no_new_privileges']=='1' and kernel['root_readonly'] is False
    assert all(kernel[k]=='0'*16 for k in ('capabilities_effective','capabilities_permitted','capabilities_bounding'))
    assert kernel['cgroup_path']=='/sys/fs/cgroup/primus.slice/primus-build.slice/'+unit
    assert kernel['cgroup']==dict(**{'cpu.max':'100000 100000','memory.max':str(2*gib),
        'memory.swap.max':'0','pids.max':'128'},oom_kill=0)
    assert len(records)==4 and all(r['UNIT']==unit and r['_BOOT_ID']==boot for r in records)
    assert len({r['INVOCATION_ID'] for r in records})==1
    groups={r['MESSAGE_ID']:r for r in records};assert set(groups)=={START,STARTED,STOP,CPU}
    assert len(groups)==len(records) and groups[STOP]['MESSAGE']==unit+': Deactivated successfully.'
    first=int(groups[START]['__REALTIME_TIMESTAMP'])/1e6
    finished=int(groups[STOP]['__REALTIME_TIMESTAMP'])/1e6
    assert first<=kernel['collected_epoch_ns']/1e9<finished<=terminal['finished_epoch']<=now
    assert finished<config['reservation']['deadline_epoch']
    actual_cpu=int(groups[CPU]['CPU_USAGE_NSEC'])/1e9
    assert 0<report['cpu_seconds']<=actual_cpu<190
    assert report['read_decode_bytes']<5*gib and report['wall_seconds']<350
    value=report['payload'];assert value['status']=='F4_WHOLE_OLD_SHADOW_COST_NOT_COMMISSIONING'
    assert value['inventory_files']==value['staged']['files'] and value['inventory_files']>0
    assert value['staged']['payload_copied'] is value['staged']['manifest_changed'] is False
    assert len(value['queries'])==6 and len({q['dataset_id'] for q in value['queries']})==6
    assert [p['phase'] for p in value['measured']]==[
        'whole_original_inventory_registration','whole_original_hash_and_same_inode_shadow',
        'six_original_sdk_tail_queries','six_private_shadow_sdk_tail_queries']
    return dict(status='PASS_OLD_COST_RECONCILED_NOT_COMMISSIONING',unit=unit,
        invocation_id=groups[STOP]['INVOCATION_ID'],actual_manager_cpu_seconds=actual_cpu,
        actual_kernel_profile_authenticated=True,actual_manager_clean_exit=True,
        original_stop_terminal_retained=True,original_debit_not_refunded=True,
        source_zip_sha256=source_pin,manifest_sha256=report['manifest_sha256'],
        consumer_released=False,updater_commissioned=False,provider_requests=0)


def run():
    resource.setrlimit(resource.RLIMIT_CPU,(8,10))
    root=correction.FINAL;config=correction.doc('config.json',root)
    terminal=correction.doc('terminal.json',root);report=correction.doc('shadow-result.json',root)
    assert time.time()<config['reservation']['deadline_epoch']-30
    raw=(root/'source.zip').read_bytes();pin=hashlib.sha256(raw).hexdigest()
    unit=config['unit']+'.service'
    fields='__REALTIME_TIMESTAMP,_BOOT_ID,INVOCATION_ID,UNIT,MESSAGE,MESSAGE_ID,CPU_USAGE_NSEC'
    result=subprocess.run(['sudo','-n','journalctl','-u',unit,'-n','8','-o','json','--no-pager',
        '--output-fields='+fields],capture_output=True,timeout=10)
    assert result.returncode==0 and not result.stderr and len(result.stdout)<128*1024
    records=[json.loads(line) for line in result.stdout.splitlines()]
    boot=Path('/proc/sys/kernel/random/boot_id').read_text().strip().replace('-','')
    evidence=validate(config,report,terminal,records,boot=boot,source_pin=pin,now=time.time())
    assert hashlib.sha256((correction.a.PHYSICAL/'storage/_primus_metadata/release_manifest.json').read_bytes()).hexdigest()==report['manifest_sha256']
    exclusive_bytes(root/'actual-manager-journal.jsonl',result.stdout)
    evidence['evidence_sha256']={name:hashlib.sha256((root/name).read_bytes()).hexdigest()
        for name in ('config.json','source.zip','shadow-result.json','terminal.json','stdout.log','stderr.log',
            'actual-unit.txt','actual-manager-journal.jsonl')}
    exclusive_json(root/'old-cost-reconciliation.json',evidence)
    print(json.dumps(evidence,sort_keys=True))


if __name__=='__main__':run()
