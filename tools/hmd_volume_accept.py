"""Accept the already-mounted transaction from real readers/ACLs and health.

No data publication, consumer install, provider request or original deletion.
"""
import datetime as dt
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import subprocess

LOCAL=Path('/srv/primus/historical-market-data')
VOLUME=Path('/mnt/primus_market_data_01/primus/historical-market-data')
ART=LOCAL/'state/volume_migration/20261110/checkpoint-first'


def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()


def user(name,program,*args):
    return subprocess.check_output(['/usr/sbin/runuser','-u',name,'--','/usr/bin/python3',
        '-I','-B','-c',program,*map(str,args)],text=True,timeout=30)


def main():
    if os.getuid()!=0 or os.environ.get('PRIMUS_HMD_CHECKPOINT_VOLUME_20261110_APPROVED')!='approved':
        raise SystemExit('exact approved acceptance required')
    guard=json.loads(subprocess.check_output(['/usr/bin/python3','-I','-B',
        '/etc/primus-hmd-volume/guard.py','--require-active'],text=True))
    mounted=json.loads((ART/'cutover-mounted.json').read_text())
    copied=json.loads((ART/'copy-verified.json').read_text())
    before=json.loads((ART/'reader-before-retry1/reader-result.json').read_text())
    after=json.loads((ART/'reader-after/reader-result.json').read_text())
    for r in (before,after):
        assert r['status']=='REAL_READER_AND_CANONICAL_FOOTERS_PASS'
        assert len(r['loader_queries'])==26 and len(r['replays'])==4 and r['parquet_files']>12000
    def contract(r):return [{k:q[k] for k in ('endpoint','columns','rows','first_time','last_time')} for q in r['loader_queries']]
    assert contract(before)==contract(after),'public reader contract/sample drift'
    manifest=LOCAL/'storage/_primus_metadata/release_manifest.json'
    assert sha(manifest)==mounted['manifest_sha256']==copied['manifest_sha256']==after['manifest_sha256']==before['manifest_sha256']
    assert copied['sqlite'] and all(x['quick_check']=='ok' for x in copied['sqlite'])
    spec=importlib.util.spec_from_file_location('lifecycle','/etc/primus-hmd-volume/lifecycle.py')
    lifecycle=importlib.util.module_from_spec(spec);spec.loader.exec_module(lifecycle)
    registry=lifecycle.trusted_registry()
    for info in lifecycle.inspect_all():
        name=info['Name'].lstrip('/');entry=registry[name];lifecycle.validate(info,entry)
        assert info['State']['Running'] and not info['State']['OOMKilled']
        assert os.path.samefile(Path('/proc')/str(info['State']['Pid'])/'root'/entry['storage_destination'].lstrip('/'),LOCAL/'storage')
        lifecycle.verify_patch(name,entry)
    probe=LOCAL/'storage/.primus-cutover-acl-probe-20261110'
    forbidden=LOCAL/'storage/.primus-cutover-reader-write-probe-20261110'
    if probe.exists() or forbidden.exists():raise RuntimeError('probe already exists; preserve and investigate')
    try:
        user('bobby',"import os,sys;from pathlib import Path;p=Path(sys.argv[1]);f=p.open('xb');f.write(b'primus-volume-cutover');f.flush();os.fsync(f.fileno());f.close()",probe)
        assert probe.stat().st_dev==VOLUME.stat().st_dev
        acl=user('thanhvuong',"""import os,sys,json
from pathlib import Path
p=Path(sys.argv[1]);assert p.read_bytes()==b'primus-volume-cutover'
manifest=json.loads(Path(sys.argv[2]).read_text());assert manifest['status']=='pass'
for path,operation in [(p,lambda x:x.open('ab')),(Path(sys.argv[3]),lambda x:x.open('xb')),(Path(sys.argv[4]),lambda x:list(x.iterdir())),(Path(sys.argv[5]),lambda x:list(x.iterdir()))]:
 try:operation(path)
 except PermissionError:continue
 raise AssertionError('reader gained forbidden access:'+str(path))
print(json.dumps(dict(actual_uid=os.getuid(),groups=os.getgroups(),manifest_datasets=len(manifest['datasets']),read=True,append_denied=True,create_denied=True,private_state_denied=True,staging_denied=True)))
""",probe,manifest,forbidden,LOCAL/'state/okx_historical',VOLUME/'staging')
    finally:
        for p in (probe,forbidden):
            if p.exists():p.unlink() # Only these exact tiny acceptance probes.
    health=json.loads((LOCAL/'state/monitoring/discord_monitor.json').read_text())
    at=dt.datetime.fromisoformat(health['updated_at'].replace('Z','+00:00'))
    assert health['status']=='pass' and not health['blocked_checks']
    assert 0<=(dt.datetime.now(dt.timezone.utc)-at).total_seconds()<=300
    batch=LOCAL/'state/okx_historical/phase_h07_derivatives30/20261005-20261103-v1'
    assert sha(batch/'ledger.json')==sha(ART/'settled-ledger.json'),'paused ledger changed before accepted resume'
    references=['copy-verified.json','cutover-mounted.json','lifecycle-started.json',
        'reader-before-retry1/reader-result.json','reader-after/reader-result.json','pause-settled.json']
    result=dict(status='CANONICAL_CUTOVER_ACCEPTED',at=dt.datetime.now(dt.timezone.utc).isoformat(),
        manifest_sha256=sha(manifest),guard=guard,reader_contracts_unchanged=True,
        actual_reader_acl=json.loads(acl),same_containers=15,monitor_updated_at=health['updated_at'],
        retained_originals=mounted['original_sources'],raw_deleted=0,freeze_seconds=mounted['freeze_seconds'],
        evidence_sha256={n:sha(ART/n) for n in references},physical_reboot_test=False)
    target=ART/'canonical-cutover-accepted.json'
    with target.open('x') as f:json.dump(result,f,sort_keys=True);f.write('\n');f.flush();os.fsync(f.fileno())
    print(json.dumps(result,sort_keys=True),flush=True)


if __name__=='__main__':main()
