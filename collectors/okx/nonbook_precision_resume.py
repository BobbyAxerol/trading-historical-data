"""Pinned complete-prefix reuse primitives, NOT a launcher or retry grant.

Caller must separately pin/approve the terminal attempt, source, new one-use
registration/deadline, same cumulative transport ledger and resource guards.
These helpers never renew authority, launch containers, open HTTP, or publish.
"""
import hashlib
from pathlib import Path
import time

from .history_storage import NONBOOK_NUMERIC_PROFILE
from .nonbook_archive import encode_zip, verify_completed
from .nonbook_recovery import decode_receipt
from .nonbook_t1 import require
from .nonbook_t1_capture import PROFILES
from .numeric_archive import atomic_json, sha
from .supplement_plan import START, END

MIB = 1024**2


def _order(plan):
    pilot = plan['pilot_file_keys']
    keys = [i['logical_file_key'] for i in plan['files']]
    require(len(pilot) == len(set(pilot)) == 8 and len(keys) == len(set(keys)) == 248
        and set(pilot) <= set(keys), 'PRECISION_EXACT248_SCOPE')
    return pilot + [k for k in keys if k not in pilot]


def review_completed_prefix(root, plan, *, checkpoint_sha256, qualification_sha256,
                            guard, expected_files=87, read_cap=512*MIB):
    """Read-only review. Pins MUST come from a trusted terminal registration.

    Hash ALL completed raw/ledger/Parquet, not guessed orphan destinations.
    No fresh CRC/market scan: prior pinned EOF receipts remain the proof.
    Failed partials are deliberately not inspected or adopted here.
    """
    require(type(expected_files) is int and expected_files == 87
        and type(read_cap) is int and 0 < read_cap <= 512*MIB, 'PRECISION_REVIEW_SCOPE_CAP')
    return _review_prefix(root, plan, checkpoint_sha256=checkpoint_sha256,
        qualification_sha256=qualification_sha256, guard=guard, expected_files=expected_files,
        read_cap=read_cap, checkpoint_name='recovery-r2-checkpoint.json', ignore_reused=False)


def review_r4_completed_prefix(root, plan, *, checkpoint_sha256, qualification_sha256,
                               guard, expected_files, read_cap=16*1024**3):
    """ONE R4: trusted FINAL R3 checkpoint; no latest/orphan discovery."""
    require(type(expected_files) is int and 87 <= expected_files < 248
        and type(read_cap) is int and 0 < read_cap <= 16*1024**3, 'PRECISION_R4_REVIEW_SCOPE_CAP')
    return _review_prefix(root, plan, checkpoint_sha256=checkpoint_sha256,
        qualification_sha256=qualification_sha256, guard=guard, expected_files=expected_files,
        read_cap=read_cap, checkpoint_name='recovery-r3-checkpoint.json', ignore_reused=True)


def _review_prefix(root, plan, *, checkpoint_sha256, qualification_sha256, guard,
                   expected_files, read_cap, checkpoint_name, ignore_reused):
    root = Path(root).absolute()
    require(root.resolve() == root, 'PRECISION_REVIEW_PHYSICAL_ROOT')
    used = 0

    def source(relative):
        path = root/relative
        require(isinstance(relative, str) and not Path(relative).is_absolute()
            and '..' not in Path(relative).parts and path.resolve() == path and path.is_file(),
            'PRECISION_TRUSTED_SOURCE_PATH')
        return path

    def charge(count):
        nonlocal used
        used += count
        require(used <= read_cap, 'PRECISION_REVIEW_READ_CAP')
        guard()

    def receipt(relative, pin):
        path = source(relative)
        require(path.stat().st_size <= 4*MIB, 'PRECISION_RECEIPT_CAP')
        raw = path.read_bytes();charge(len(raw))
        require(hashlib.sha256(raw).hexdigest() == pin, 'PRECISION_RECEIPT_PIN')
        return decode_receipt(raw)

    checkpoint = receipt(checkpoint_name, checkpoint_sha256)
    qualified = receipt('recovery-r2-qualification.json', qualification_sha256)
    order = _order(plan)
    refs = checkpoint['files']
    require(checkpoint['status'] == 'PRIVATE_FILES_COMMITTED' and len(refs) == expected_files
        and [r['logical_file_key'] for r in refs] == order[:expected_files], 'PRECISION_EXACT_COMMITTED_PREFIX')
    def compared(items):
        return [{k:v for k,v in r.items() if not (ignore_reused and k == 'reused')} for r in items]
    require(qualified['status'] == 'ALL_EIGHT_SCHEMA_UNITS_EOF_NATIVE_OVERLAP_PASS'
        and compared(qualified['numeric']) == compared(refs[:8]) and qualified['consumer_released'] is False
        and qualified['raw_deleted'] == 0 and len(qualified['proofs']) == 8
        and [p['logical_file_key'] for p in qualified['proofs']] == order[:8], 'PRECISION_EIGHT_QUALIFIED')
    items = {i['logical_file_key']: i for i in plan['files']}
    for proof in qualified['proofs']:
        receipt('overlap-'+proof['logical_file_key']+'.json', proof['overlap_sha256'])
    for ref in refs:
        relative = ref['candidate_relative']
        report = receipt(relative+'/candidate.json', ref['report_sha256'])
        key = ref['logical_file_key'];item = items[key]
        require(report['source'] == dict({k: item[k] for k in
            ('logical_file_key', 'filename', 'module', 'inst_type', 'scope', 'bucket_ms')},
            content_sha256=report['raw_sha256']), 'PRECISION_COMPLETE_SOURCE_BINDING')
        raw = source('download/blobs/'+report['raw_sha256']+'.zip')
        source(relative+'/events.sqlite')
        for part in report['parts']:
            source(relative+'/'+part['path'])
        # verify_completed hashes AND parses the receipt (two additional reads).
        charge(2*(root/relative/'candidate.json').stat().st_size + raw.stat().st_size
               + report['private_ledger_bytes'] + sum(p['bytes'] for p in report['parts']))
        verified = verify_completed(root/relative, raw, expected_report_sha256=ref['report_sha256'],
                                    guard=guard, read_cap=read_cap)
        require(ref['rows'] == verified['selected_rows'] and ref['parts'] == len(verified['parts'])
            and ref['duplicates'] == verified['same_value_duplicate_rows']
            and ref['conflicting_revisions'] == verified['conflicting_revision_rows'] == 0,
            'PRECISION_COMPLETE_COUNTS')
    return dict(status='VERIFIED_COMPLETE_FILE_PREFIX_NOT_EXECUTION_AUTHORITY', files=refs,
        checkpoint_sha256=checkpoint_sha256, qualification_sha256=qualification_sha256,
        read_charged_bytes=used, consumer_released=False, raw_deleted=0, execution_approved=False)


def continue_verified_prefix(root, plan, review, ledger, urls, *, opener, guard,
                             encoder=encode_zip, now=time.time, emit=print):
    """Caller owns fresh ONE-r3 authority/locks/deadline and cumulative guards.

    Never touch the old 87 destinations or re-run their GET/REST/conversion.
    ledger.capture reuses the hash-verified CAPTURED failed raw, no new GET.
    Any error propagates; a failed partial is retained, never auto-retried.
    """
    order = _order(plan);root = Path(root)
    require(review['status'] == 'VERIFIED_COMPLETE_FILE_PREFIX_NOT_EXECUTION_AUTHORITY'
        and review['execution_approved'] is False and len(review['files']) == 87
        and [r['logical_file_key'] for r in review['files']] == order[:87], 'PRECISION_REVIEW_REQUIRED')
    return _continue_prefix(root, plan, review, ledger, urls, opener=opener, guard=guard,
        encoder=encoder, now=now, emit=emit, generation='r3', namespace='numeric-recovery-v3')


def continue_r4_verified_prefix(root, plan, review, ledger, urls, *, opener, guard,
                                encoder=encode_zip, now=time.time, emit=print, ledger_cap_bytes=None):
    """ONE R4 only; every verified complete file is skipped, partials retained."""
    order = _order(plan);count = len(review['files'])
    require(review['status'] == 'VERIFIED_COMPLETE_FILE_PREFIX_NOT_EXECUTION_AUTHORITY'
        and review['execution_approved'] is False and 87 <= count < 248
        and [r['logical_file_key'] for r in review['files']] == order[:count],
        'PRECISION_R4_REVIEW_REQUIRED')
    require(ledger_cap_bytes is None or (type(ledger_cap_bytes) is int and ledger_cap_bytes == 512*MIB),
        'PRECISION_R4_SQLITE_APPROVED_CAP')
    return _continue_prefix(root, plan, review, ledger, urls, opener=opener, guard=guard,
        encoder=encoder, now=now, emit=emit, generation='r4', namespace='numeric-recovery-v4',
        ledger_cap_bytes=ledger_cap_bytes)


def _continue_prefix(root, plan, review, ledger, urls, *, opener, guard, encoder, now,
                      emit, generation, namespace, ledger_cap_bytes=None):
    order = _order(plan);root = Path(root)
    items = {i['logical_file_key']: i for i in plan['files']}
    completed = [dict(r, reused=True) for r in review['files']]
    count = len(completed);target = root/namespace
    guard(True);target.mkdir(exist_ok=False)

    def checkpoint():
        atomic_json(root/('recovery-'+generation+'-checkpoint.json'), dict(status='PRIVATE_FILES_COMMITTED',
            files=completed, **ledger.summary(), prior_checkpoint_sha256=review['checkpoint_sha256'],
            pilot_qualification_sha256=review['qualification_sha256'],
            new_numeric_profile=NONBOOK_NUMERIC_PROFILE))

    checkpoint()
    for key in order[count:]:
        guard(True);item = items[key]
        receipt = ledger.capture(key, urls[key], opener=opener)
        raw = root/'download'/receipt['path']
        used = sum(p.stat().st_size for p in root.rglob('*') if p.is_file())
        cap = min(1536*MIB, 12*1024**3-used-64*MIB)
        require(cap > 16*MIB, 'PRECISION_REMAINING_ALL_OUTPUT')
        output = target/key
        options = {} if ledger_cap_bytes is None else dict(ledger_cap_bytes=ledger_cap_bytes)
        report = encoder(raw, dict(item, content_sha256=receipt['content_sha256']), output,
            PROFILES[item['module']], start_ms=START, end_ms=END, observed_ms=int(now()*1000),
            guard=guard, output_cap=cap, numeric_profile=NONBOOK_NUMERIC_PROFILE, **options)
        ref = dict(logical_file_key=key, candidate_relative=str(output.relative_to(root)), reused=False,
            report_sha256=sha(output/'candidate.json'), rows=report['selected_rows'], parts=len(report['parts']),
            duplicates=report['same_value_duplicate_rows'], conflicting_revisions=report['conflicting_revision_rows'])
        completed.append(ref);checkpoint()
        emit(dict(status='T1_'+generation.upper()+'_FILE_NUMERIC_COMMITTED', completed_files=len(completed), **ledger.summary()))
    return completed
