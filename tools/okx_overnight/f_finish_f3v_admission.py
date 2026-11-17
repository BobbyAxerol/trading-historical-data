"""F3V genuine frozen F2 receipts and the SAME exact owner-approved manifest pin.

The sole admitted drift is the preserved Binance daily audit update. This
is not permission to follow latest, rollback, or modify another dataset.
"""
import copy
import hashlib
import json
import subprocess
import time
from collectors.okx.venue_bars import require
from collectors.okx.numeric_archive import sha
from tools.okx_overnight import f_finish_activation as a
from tools.okx_overnight import f_finish_f3n_admission as prior
from tools.okx_overnight import f_finish_f3v_budget as budget
from tools.okx_overnight import f3u_predecessor as frozen
from tools.okx_overnight import f_finish_f2q3_context as c
from tools.okx_overnight import f_finish_n3_finalize as final
from tools.okx_overnight import f_finish_f2_package as package
from tools.okx_overnight import f_finish_f2q3_control as actual_f2

MANIFEST='9933bdc780fab81acf99d5dfd0418552c92431267ad2ef0b17f0a888d89d31e1'
COMPLETION=prior.COMPLETION

def approved_projection(current,previous):
    require(hashlib.sha256(current).hexdigest()==MANIFEST
        and hashlib.sha256(previous).hexdigest()==prior.MANIFEST,'F3R_EXACT_TWO_OWNER_APPROVED_PINS')
    before=json.loads(previous);expected=copy.deepcopy(before)
    expected['updated_at']='2026-11-17T01:12:36+00:00'
    entry=next(v for v in expected['datasets'] if v['dataset_id']=='binance_daily_matrix')
    require(entry['audit_sha256']=='916114013941393206ea5995fd93032d34e19208b9dce09b1b30f879d11aab27',
        'F3R_EXPECTED_OLD_BINANCE_AUDIT')
    entry['audit_sha256']='ba326dd39b8a7a9d42462a96472144c21c747017adf9a123fc920f5fd9034e13'
    require(json.loads(current)==expected,'F3R_PRESERVE_ALL_DATASETS_EXACT_APPROVED_AUDIT_ONLY')
    return before,expected

def inspect_predecessor():
    authority=budget.validate_predecessors()
    # The used U start is a stopped predecessor, never a retryable worker.
    old=budget.ROOT.parent/'20261117-F3U-v1/stage-1'
    cid='d7488b9211621bf239ceb2708b14afccb17a28532cead2686db2819f94bf67af'
    actual=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',cid],timeout=20))[0]
    state=actual['State']
    require(actual['Id']==cid and state['Status']=='exited' and state['Running'] is False
        and state['Pid']==0 and state['ExitCode']==1 and state['OOMKilled'] is False
        and actual['RestartCount']==0,'F3V_ACTUAL_U_STOPPED_NO_OOM_OR_RESTART')
    require(subprocess.check_output(['sudo','-n','systemctl','show',
        'primus-hmd-okx-f3u-control-20261117.service','-p','MainPID','--value'],timeout=20).strip()==b'0',
        'F3V_OLD_U_CONTROLLER_NOT_STILL_RUNNING')
    require(sha(old/'source.zip')=='649ea6b93eec0674040d5a9b60aaff18a83df4c93941a0aaa10f72b7f71c2a38',
        'F3V_RETAIN_EXACT_STOPPED_U_SOURCE_ARCHIVE')
    frozen.checkout_map(a.document(old/'config.json')['source_sha256'],lambda name:a.read(a.REPO/name))
    require(a.document(budget.ROOT/'authority.json')['manifest_sha256']==MANIFEST,'F3V_OWNER_APPROVED_SAME_READ_PIN')
    actual_f2.prior.clean_prior();frozen.frozen_configs()
    actual_f2.old_inputs();frozen.frozen_a1()
    for path,pin in ((final.WORK/'completion.json',COMPLETION),
        (final.WORK/'released.json',prior.RELEASED),(c.ROOT/'publication/prepared.json',prior.PREPARED),
        (c.PACKET/'settlement.json',prior.SETTLED)):
        require(sha(path)==pin,'F3R_EXACT_GENUINE_F2_SUCCESS_NOT_PRIOR_FAILURE')
    complete=a.document(final.WORK/'completion.json');released=a.document(final.WORK/'released.json')
    prepared=a.document(c.ROOT/'publication/prepared.json');settled=a.document(c.PACKET/'settlement.json')
    require(complete['status']==released['status']=='N3_F2_ACTUAL_BOTH_USERS_RELEASE_PASS'
        and complete['failure'] is None and complete['published_manifest'] is complete['consumer_released'] is True
        and complete['reservation_settled'] is complete['actual_terminal_known'] is True
        and complete['manifest_sha256']==released['manifest_sha256']==prior.MANIFEST
        and c.FIRST<=complete['finished_epoch']<=min(time.time(),c.DEADLINE)
        and settled['status']=='PASS' and settled['debit']==c.CAPS
        and settled['exactly_one_global_packet_debit'] is True
        and a.document(final.WORK/'cas.json')==dict(previous_sha256=c.MANIFEST,manifest_sha256=prior.MANIFEST),
        'F3R_SETTLED_TIMELY_F2_CAS_AND_REAL_USER_SUCCESS')
    previous=prior.canonical_proposal(a.read(c.ROOT/'publication/work/proposed-manifest.json'))
    approved_projection(a.read(a.PHYSICAL/'storage/_primus_metadata/release_manifest.json'),previous)
    package.witnesses_unchanged(a.PHYSICAL/'storage'/package.PREFIX,c.ROOT/'publication/post-acl.jsonl',
        prepared['post_acl'],guard=lambda:None,charge=lambda kind,size:None)
    require(set(released['probes'])=={mode+'-'+user for mode in ('shadow','post') for user in ('bobby','thanhvuong')}
        and all(v['status']=='ACTUAL_F2_USER_PROBE_PASS_NOT_PUBLICATION' and len(v['queries'])==6
            and v['environment_changed'] is v['manifest_changed'] is False for v in released['probes'].values()),
        'F3R_FOUR_PINNED_ACTUAL_PREDECESSOR_USER_PROBES')
    return dict(status='F3N_AUTHENTICATED_GENUINE_N3_F2_RELEASE_NOT_WORKER_ADMISSION',
        manifest_sha256=MANIFEST,predecessor_receipt_sha256=COMPLETION,
        actual_container_id=c.CID,observed_epoch=time.time(),manifest_adopted=True,
        explicit_owner_approved_pin_only=True)
