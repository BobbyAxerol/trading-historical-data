"""Authenticate the genuine N3 release directly, never relabel old F2 failure."""
import hashlib
import json
from pathlib import Path
import subprocess
import time
from collectors.okx.venue_bars import require
from collectors.okx.numeric_archive import sha
from tools.okx_overnight import f_finish_activation as a
from tools.okx_overnight import f_finish_f2q3_context as c
from tools.okx_overnight import f_finish_f2q3_control as actual_f2
from tools.okx_overnight import f_finish_f2_package as package
from tools.okx_overnight import f_finish_n3_finalize as final
from tools.okx_overnight.native_unit_receipt import parse
from loaders.okx_venue import OHLCV_ID

MANIFEST='039919a1356361afd2924b790bb93dab082014653f481d74dff6b5ee18ee6db4'
COMPLETION='539c83ac64ff4f0928e601ba42c8a5695a969d7d221ee224996572e4de62fd65'
RELEASED='244b096fced8b993f6417a0330f3f164a82e6891c66c6dd1e65a89cfc0bf09c1'
PREPARED='ef3108e00d9908d02e5e0a1b2b2cfe7b1e2dbab24d81c2511651de5fe21e1381'
SETTLED='c65d5ce4a50129a8cce204cade50db1668df68df02d51883cf2067a1314994f6'

def canonical_proposal(raw):
    require(type(raw) is bytes and 0<len(raw)<=4*1024**2,'F3N_BOUNDED_SAVED_PROJECTION')
    return (json.dumps(json.loads(raw),indent=2,sort_keys=True)+'\n').encode()

def inspect_predecessor():
    actual_f2.prior.clean_prior();actual_f2.prior.immutable_predecessors()
    actual_f2.checked_config();reg,result,actual=actual_f2.old_inputs();a.frozen_a1()
    for path,pin in ((final.WORK/'completion.json',COMPLETION),(final.WORK/'released.json',RELEASED),
                     (c.ROOT/'publication/prepared.json',PREPARED),(c.PACKET/'settlement.json',SETTLED)):
        require(sha(path)==pin,'F3N_EXACT_GENUINE_PREDECESSOR_RECEIPT_PINS')
    complete=a.document(final.WORK/'completion.json');released=a.document(final.WORK/'released.json')
    prepared=a.document(c.ROOT/'publication/prepared.json');settled=a.document(c.PACKET/'settlement.json')
    require(complete['status']==released['status']=='N3_F2_ACTUAL_BOTH_USERS_RELEASE_PASS'
        and complete['failure'] is None and complete['consumer_released'] is complete['published_manifest'] is True
        and complete['reservation_settled'] is complete['actual_terminal_known'] is True
        and complete['manifest_sha256']==released['manifest_sha256']==MANIFEST
        and settled['status']=='PASS' and settled['debit']==c.CAPS and
        settled['exactly_one_global_packet_debit'] is True,'F3N_TIMELY_SETTLED_ACTUAL_RELEASE')
    require(c.FIRST<=complete['finished_epoch']<=min(time.time(),c.DEADLINE)
        and a.document(final.WORK/'cas.json')==dict(previous_sha256=c.MANIFEST,manifest_sha256=MANIFEST),
        'F3N_ORIGINAL_N3_CAS_CLOCK_NO_REPIN')
    current=a.read(a.PHYSICAL/'storage/_primus_metadata/release_manifest.json')
    require(hashlib.sha256(current).hexdigest()==MANIFEST and
        canonical_proposal(a.read(c.ROOT/'publication/work/proposed-manifest.json'))==current,
        'F3N_EXACT_CURRENT_APPROVED_PROJECTION_NOT_LATEST')
    entry=next(x for x in json.loads(current)['datasets'] if x['dataset_id']==OHLCV_ID)
    require(entry['release_index_reference']==prepared['snapshot_reference']
        and entry['reader_artifact_reference']==prepared['reader']['reference'],
        'F3N_SAME_QUALIFIED_F2_READER_AND_DATA')
    package.witnesses_unchanged(a.PHYSICAL/'storage'/package.PREFIX,c.ROOT/'publication/post-acl.jsonl',
        prepared['post_acl'],guard=lambda:None,charge=lambda kind,size:None)
    require(set(released['probes'])=={m+'-'+u for m in ('shadow','post') for u in ('bobby','thanhvuong')},
        'F3N_FOUR_ACTUAL_ORIGINAL_F2_USER_RECEIPTS')
    for name,value in released['probes'].items():
        if name=='shadow-bobby':
            proof=a.document(final.WORK/'shadow-bobby-reused.json')
            require(proof['receipt']==value and proof['reexecuted'] is False and
                proof['original_log_sha256']==sha(c.ROOT/'publication'/(actual_f2.probe.NAME+name+'.log')),
                'F3N_ORIGINAL_BOBBY_NOT_RELABELED')
        else:
            require(a.document(final.WORK/(name+'-receipt.json'))==value,'F3N_ORIGINAL_USER_RECEIPT_FILE')
        require(value['status']=='ACTUAL_F2_USER_PROBE_PASS_NOT_PUBLICATION'
            and value['mode']+'-'+value['username']==name and len(value['queries'])==6 and
            value['environment_changed'] is value['manifest_changed'] is False,
            'F3N_EXACT_REAL_USER_CONTENTS')
    phase=Path('/sys/fs/cgroup'+actual_f2.probe.CGROUP)
    require('populated 0' in (phase/'cgroup.events').read_text(),'F3N_NO_PUBLICATION_USER_STILL_RUNNING')
    return dict(status='F3N_AUTHENTICATED_GENUINE_N3_F2_RELEASE_NOT_WORKER_ADMISSION',
        manifest_sha256=MANIFEST,predecessor_receipt_sha256=COMPLETION,
        actual_container_id=c.CID,observed_epoch=time.time(),manifest_adopted=False)
