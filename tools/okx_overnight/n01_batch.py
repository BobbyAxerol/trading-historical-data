"""Prepared183-prefix batch continuation. NO CLI, launcher or execution grant.

An authorized future worker must bind terminal/source/old-cost pins, exclusive
registration, absolute deadline, transport amendment, locks and every guard.
Calling these helpers does NOT renew the expired N01 authority.
"""
from pathlib import Path

from collectors.okx.nonbook_batch import encode_zip
from collectors.okx.nonbook_input import BATCH_STATUS, BATCH_TRANSPORT
from collectors.okx.nonbook_precision_resume import _order, _review_prefix
from collectors.okx.nonbook_t1 import require
from collectors.okx.nonbook_t1_capture import PROFILES
from collectors.okx.numeric_archive import atomic_json, sha
from collectors.okx.supplement_plan import START, END

GIB=1024**3
CHECKPOINT='n01-a1-checkpoint.json'
CHECKPOINT_SHA='274e51ac7b08fb7082c60625430a015c7149f8a44575f1a04d65d53a581301bb'
GENERATION='n01-b1'
RAW184_SHA='656b081d50b87c26b99aa4c4989c5ca8abf8ce7f99e83023dba90ccc21004cf9'


def review183(root, plan, *, qualification_sha256, guard, remaining_read_cap):
    """Hash/reuse exact183 only under future cumulative guards; no authority."""
    require(type(remaining_read_cap) is int and 0 < remaining_read_cap <= 64*GIB,
        'N01_B1_REMAINING_READ_CAP')
    return _review_prefix(root,plan,checkpoint_sha256=CHECKPOINT_SHA,
        qualification_sha256=qualification_sha256,guard=guard,expected_files=183,
        read_cap=remaining_read_cap,checkpoint_name=CHECKPOINT,ignore_reused=True)


def continue183(root, plan, review, ledger, urls, *, opener, guard, observed_ms,
                remaining_output_bytes, emit, encoder=encode_zip, generation=GENERATION,
                ledger_commit_mode='part', before_pilot=None, pilot_gate=None):
    """Skip183; recover sealed raw184 without GET, encode only remaining65.

    A new physical namespace/checkpoint is mandatory. Old incomplete file184
    is retained, never adopted. File commits require EOF/no conflicts first.
    No retry loop, new budget, background process or publication is created.
    """
    root=Path(root);order=_order(plan)
    require(root.is_absolute() and root.resolve()==root
        and type(observed_ms) is int and observed_ms>=END
        and review['status']=='VERIFIED_COMPLETE_FILE_PREFIX_NOT_EXECUTION_AUTHORITY'
        and review['execution_approved'] is False and len(review['files'])==183
        and review['checkpoint_sha256']==CHECKPOINT_SHA
        and [r['logical_file_key'] for r in review['files']]==order[:183],
        'N01_B1_EXACT_VERIFIED183_REQUIRED')
    refs=[dict(r,reused=True) for r in review['files']]
    items={item['logical_file_key']:item for item in plan['files']}
    require((generation,ledger_commit_mode)==(GENERATION,'part') and before_pilot is None and pilot_gate is None
        or (generation,ledger_commit_mode)==('n01-b2','archive_eof')
            and callable(before_pilot) and callable(pilot_gate), 'N01_EXPLICIT_GENERATION_MODE')
    target=root/('numeric-'+generation);checkpoint=root/(generation+'-checkpoint.json')
    require(not target.exists() and not checkpoint.exists(),'N01_B1_ONE_NEW_DESTINATION_ONLY')
    guard(True);target.mkdir(exist_ok=False)
    def commit():
        atomic_json(checkpoint,dict(status='PRIVATE_FILES_COMMITTED',files=refs,
            prior_checkpoint_sha256=CHECKPOINT_SHA,generation=generation,
            transport_profile=BATCH_TRANSPORT,**ledger.summary()))
    commit()
    for offset,key in enumerate(order[183:]):
        guard(True)
        available=remaining_output_bytes()
        require(type(available) is int and available>=0,'N01_B1_MEASURED_REMAINING_OUTPUT')
        cap=min(4*GIB,available-64*1024**2)
        require(cap>2*GIB+8*1024**2,'N01_B1_NO_OUTPUT_QUOTA_RESET')
        if offset==0 and before_pilot is not None: before_pilot()
        # recover() cannot reserve a request or invoke the network opener.
        receipt=ledger.recover(key) if offset==0 else ledger.capture(key,urls[key],opener=opener)
        require(offset!=0 or receipt['content_sha256']==RAW184_SHA,'N01_B1_EXACT_SEALED_RAW184')
        item=items[key];output=target/key
        options={} if ledger_commit_mode=='part' else dict(ledger_commit_mode=ledger_commit_mode)
        report=encoder(root/'download'/receipt['path'],dict(item,content_sha256=receipt['content_sha256']),
            output,PROFILES[item['module']],start_ms=START,end_ms=END,observed_ms=observed_ms,
            guard=guard,output_cap=cap,ledger_cap_bytes=GIB,**options)
        require(report['status']==BATCH_STATUS and report['transport_profile']==BATCH_TRANSPORT
            and report['all_source_rows_validated'] is True
            and report['conflicting_revision_rows']==0 and report['consumer_released'] is False
            and report['raw_deleted']==0,'N01_B1_EXACT_EOF_NO_CONFLICT_BEFORE_COMMIT')
        if offset==0 and pilot_gate is not None: pilot_gate(report,item,output,ledger)
        refs.append(dict(logical_file_key=key,candidate_relative=str(output.relative_to(root)),reused=False,
            report_sha256=sha(output/'candidate.json'),rows=report['selected_rows'],parts=len(report['parts']),
            duplicates=report['same_value_duplicate_rows'],conflicting_revisions=0))
        commit();emit(dict(status=generation.upper().replace('-','_')+'_FILE_COMMITTED',
            completed_files=len(refs),**ledger.summary()))
    return refs
