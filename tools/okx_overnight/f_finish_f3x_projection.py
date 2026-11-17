"""Independent F3X fixed-reader projection; not an attestation, ACL writer or CAS.

Only two already published datasets receive a code-only artifact/qualification
pointer. Original snapshot/catalogue/source/schema, masks and every unrelated
dataset remain identical. The controller owns actual predecessor, kernel,
native/wheel/two-user/terminal and single-writer publication evidence.
"""
import copy
from datetime import datetime
import hashlib
import json
import math
import re

from collectors.okx.catalog import strict_json
from collectors.okx.venue_bars import require
from loaders.okx_snapshot_catalog import reference
from storage_manifest import validate_accepted_release_manifest
from tools.okx_overnight.n03_package import new_reader_version
from tools.okx_overnight.f_finish_f3_inventory import CORE,BOOK

PREFIX='crypto/okx/reader_qualification/version=v1/snapshot=20261115F3v1'
TARGETS={'okx_core_history_v1':CORE,'okx_eth_coin_derivatives_v1':BOOK}
MIB=1024**2


def project(previous_raw,*,expected_previous_sha256,wheel,qualification,stamp):
    require(type(previous_raw) is bytes and 0<len(previous_raw)<=4*MIB
        and type(expected_previous_sha256) is str
        and re.fullmatch('[0-9a-f]{64}',expected_previous_sha256)
        and hashlib.sha256(previous_raw).hexdigest()==expected_previous_sha256,
        'F3_EXACT_AUTHENTICATED_PREDECESSOR_BYTES_NOT_LATEST_REPIN')
    # Validate ambiguity/nonfinite tokens with the strict source parser first.
    # The canonical writer uses standard JSON primitives, not source-price
    # Decimals. Decode the SAME authenticated bytes into its representation;
    # never stringify numbers or cast data-price Decimals globally.
    strict_json(previous_raw)
    def finite_writer_number(text):
        value=float(text)
        require(math.isfinite(value),'F3X_NONFINITE_CANONICAL_WRITER_NUMBER')
        return value
    previous=validate_accepted_release_manifest(json.loads(previous_raw,parse_float=finite_writer_number))
    require(type(wheel) is dict and set(wheel)=={'path','sha256','version'},
        'F3_EXACT_CODE_ONLY_READER_REFERENCE')
    new_reader_version(previous,wheel['version'])
    reference({k:wheel[k] for k in ('path','sha256')});qualification=reference(qualification)
    require(wheel['path']==PREFIX+'/primus_historical_market_data-'+wheel['version']+'-py3-none-any.whl'
        and qualification['path']==PREFIX+'/qualification.json',
        'F3_NEW_CODE_AND_NATIVE_QUALIFICATION_SAME_PREFIX')
    require(type(stamp) is str and 0<len(stamp)<=64,'F3_EXPLICIT_PUBLICATION_STAMP')
    try:timestamp=datetime.fromisoformat(stamp.replace('Z','+00:00'))
    except ValueError:require(False,'F3_VALID_PUBLICATION_TIMESTAMP')
    require(timestamp.tzinfo is not None,'F3_PUBLICATION_TIMESTAMP_HAS_TIMEZONE')
    result=copy.deepcopy(previous);found=set()
    for entry in result['datasets']:
        name=entry['dataset_id']
        if name not in TARGETS:continue
        old=next(v for v in previous['datasets'] if v['dataset_id']==name)
        require(reference(entry.get('release_index_reference'))['sha256']==TARGETS[name]
            and isinstance(entry.get('reader_artifact_reference'),dict),
            'F3_ONLY_ORIGINAL_ACCEPTED_CORE_AND_NATIVE_BOOK_SNAPSHOTS')
        reference({k:entry['reader_artifact_reference'][k] for k in ('path','sha256')})
        entry['reader_artifact_reference']=copy.deepcopy(wheel)
        entry['reader_qualification_reference']=dict(qualification)
        if 'reader_version' in entry:entry['reader_version']=wheel['version']
        restored=copy.deepcopy(entry)
        for key in ('reader_artifact_reference','reader_qualification_reference','reader_version'):
            if key in old:restored[key]=copy.deepcopy(old[key])
            else:restored.pop(key,None)
        require(restored==old,'F3_SNAPSHOT_CATALOGUE_SCHEMA_SOURCE_AND_MASKS_UNCHANGED')
        found.add(name)
    require(found==set(TARGETS),'F3_BOTH_ORIGINAL_DATASETS_REQUIRED_NO_PARTIAL_OR_NEW_DATASET')
    result['updated_at']=stamp
    validated=validate_accepted_release_manifest(result)
    # The actual atomic storage writer uses indented/sorted JSON. A compact
    # semantic serialization would predict a DIFFERENT CAS hash and make
    # shadow/post gates fail even when exactly the intended content is written.
    raw=(json.dumps(validated,indent=2,sort_keys=True,allow_nan=False)+'\n').encode('utf-8')
    require(0<len(raw)<=4*MIB,'F3_BOUNDED_PROPOSED_MANIFEST')
    return dict(status='F3_PRIVATE_READER_POINTER_PROJECTION_NOT_PUBLICATION',
        previous_sha256=expected_previous_sha256,manifest=validated,manifest_bytes=raw,
        manifest_sha256=hashlib.sha256(raw).hexdigest(),changed_dataset_ids=sorted(TARGETS),
        existing_snapshot_payload_rewritten=False,quarantine_unmasked=0,
        source_native_data_accepted_by_projection=False,actual_two_user_gate=False,
        manifest_changed=False,consumer_released=False,network_requests=0,raw_deleted=0)
