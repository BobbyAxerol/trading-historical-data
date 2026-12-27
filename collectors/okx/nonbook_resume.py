"""Explicitly approved T1-r1 orchestration; no default opener or authority."""
import hashlib
from pathlib import Path
import time

from .history_ingest import encoded
from .nonbook_archive import encode_zip
from .nonbook_t1 import require
from .nonbook_t1_capture import PROFILES, select_overlap_sample, rest_crosscheck
from .numeric_archive import atomic_json, sha
from .supplement_plan import START, END
from .nonbook_deadline import APPROVED_AMENDMENT, effective_deadline, amendment_sha
from .nonbook_recovery import PINS
from .nonbook_t1 import INVENTORY

EVIDENCE_FIELDS=('original_receipt_pins','observed_ledger_sha256','reusable_candidates',
    'reviewed_overlaps','redo_file_key','new_numeric_relative','cpu_seconds_charged',
    'http_attempts_charged','response_bytes_charged','deadline_epoch')


def evidence_sha(review):
    """Stable evidence identity, not a grant; remaining wall naturally changes."""
    return hashlib.sha256(encoded({k:review[k] for k in EVIDENCE_FIELDS})).hexdigest()


def require_retry_authority(recovery, original, review, *, now):
    if recovery.get('status')=='OWNER_APPROVED_ONE_RETRY_T1_R2':
        from .nonbook_r2 import require_r2_authority
        return require_r2_authority(recovery,original,review,now=now)
    amendment=recovery.get('deadline_amendment')
    require(amendment is None or amendment==APPROVED_AMENDMENT,'T1_R1_AMENDMENT_GENERATION')
    active_deadline=effective_deadline(original['deadline_epoch'],amendment,
        packet_sha256=PINS['registration.json'],inventory_sha256=INVENTORY,now=now)
    if amendment is not None:
        require(recovery.get('deadline_amendment_sha256')==amendment_sha(amendment)
            and recovery.get('original_deadline_epoch')==original['deadline_epoch']==review['deadline_epoch']
            and amendment['review_evidence_sha256']==evidence_sha(review)
            and amendment['http_attempts_charged']==review['http_attempts_charged']
            and amendment['response_bytes_charged']==review['response_bytes_charged'],
            'T1_R1_AMENDMENT_EVIDENCE_OR_COSTS')
    require(recovery['status']=='OWNER_APPROVED_ONE_RETRY_T1_R1'
        and recovery['deadline_epoch']==active_deadline
        and original['deadline_epoch']==review['deadline_epoch']
        and now<active_deadline-60 and (amendment is not None or not review['deadline_expired'])
        and recovery['prior_cpu_seconds_charged']==review['cpu_seconds_charged']==220
        and recovery['review_evidence_sha256']==evidence_sha(review)
        and recovery['old_budgets_reset'] is False and recovery['raw_deleted']==0,
        'T1_R1_AUTHORITY_DEADLINE_OR_EVIDENCE')


def continue_files(root, plan, review, ledger, urls, *, opener, guard,
                   encoder=encode_zip, crosscheck=rest_crosscheck,
                   select_sample=select_overlap_sample, now=time.time, emit=print,attempt='r1'):
    """Caller owns locks, original deadline/resources and exact review/grant.

    Five completed receipts and six newly reviewed REST proofs are reused;
    failed partial output is never visited or adopted. Only new attempt receipts
    are written. All eight pilot gates precede any remaining archive GET.
    """
    require(attempt in {'r1','r2'},'T1_EXACT_RECOVERY_GENERATION')
    prefix='recovery-'+attempt;target_name='numeric-recovery-v'+attempt[1:]
    root=Path(root);pilot=plan['pilot_file_keys']
    items={i['logical_file_key']:i for i in plan['files']}
    require(len(pilot)==8 and len(items)==248 and set(pilot)<=set(items), 'T1_R1_EXACT_SCOPE')
    completed=[dict(r,reused=True) for r in review['reusable_candidates']]
    proofs=[dict(logical_file_key=r['logical_file_key'],overlap_sha256=r['proof_sha256'],
        review_basis=r['review_basis']) for r in review['reviewed_overlaps']]
    require([r['logical_file_key'] for r in completed]==pilot[:5]
        and [r['logical_file_key'] for r in proofs]==pilot[:6]
        and all(r['sample_membership_verified'] is True for r in review['reviewed_overlaps'])
        and review['new_numeric_relative']==target_name,'T1_R1_REVIEW_PREFIX')
    target=root/target_name;guard();target.mkdir(exist_ok=False)

    def checkpoint():
        atomic_json(root/f'{prefix}-checkpoint.json',dict(status='PRIVATE_FILES_COMMITTED',
            files=completed,**ledger.summary(),original_deadline_epoch=review['deadline_epoch']))

    checkpoint()
    def process(key, qualification=False):
        guard(True);item=items[key];receipt=ledger.capture(key,urls[key],opener=opener)
        raw=root/'download'/receipt['path']
        if qualification and key not in {p['logical_file_key'] for p in proofs}:
            sample=select_sample(raw,item,guard=guard)
            crosscheck(root,item,sample,ledger,opener=opener,guard=guard)
            proofs.append(dict(logical_file_key=key,overlap_sha256=sha(root/f'overlap-{key}.json'),
                review_basis=f'NEW_T1_{attempt.upper()}_NATIVE_REST_OVERLAP'))
        used=sum(p.stat().st_size for p in root.rglob('*') if p.is_file())
        cap=min(1536*1024**2,12*1024**3-used-64*1024**2)
        require(cap>16*1024**2,'T1_REMAINING_OUTPUT_TOO_SMALL')
        output=target/key
        report=encoder(raw,dict(item,content_sha256=receipt['content_sha256']),output,PROFILES[item['module']],
            start_ms=START,end_ms=END,observed_ms=int(now()*1000),guard=guard,output_cap=cap)
        ref=dict(logical_file_key=key,candidate_relative=str(output.relative_to(root)),reused=False,
            report_sha256=sha(output/'candidate.json'),rows=report['selected_rows'],parts=len(report['parts']),
            duplicates=report['same_value_duplicate_rows'],conflicting_revisions=report['conflicting_revision_rows'])
        completed.append(ref);checkpoint()
        emit(encoded(dict(status=f'T1_{attempt.upper()}_FILE_NUMERIC_COMMITTED',completed=len(completed),**ref,**ledger.summary())).decode())
    for key in pilot[5:]:process(key,True)
    require(len(completed)==8 and len(proofs)==8
        and [r['logical_file_key'] for r in proofs]==pilot
        and all(r['conflicting_revisions']==0 for r in completed),'T1_ALL_EIGHT_QUALIFICATION_GATE')
    atomic_json(root/f'{prefix}-qualification.json',dict(status='ALL_EIGHT_SCHEMA_UNITS_EOF_NATIVE_OVERLAP_PASS',
        numeric=completed.copy(),proofs=proofs,consumer_released=False,raw_deleted=0,
        historical_factors_known=False,full_market_completeness_claimed=False))
    emit(encoded(dict(status=f'T1_{attempt.upper()}_ALL_EIGHT_QUALIFIED',completed=8,**ledger.summary())).decode())
    for item in plan['files']:
        if item['logical_file_key'] not in pilot:process(item['logical_file_key'])
    return completed
