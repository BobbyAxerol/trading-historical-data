"""Bind authentic final T1 receipts AFTER clean248; metadata only, no writes.

No latest/glob discovery and no raw/Parquet hashing here. Those bytes must be
audited inside A1. The immutable inventory records exact source/part identities
and a deterministic <=16part/65536row full-pipeline measurement selection.
"""
import hashlib
import json
from pathlib import Path, PurePosixPath

from collectors.okx.history_storage import LEGACY_NUMERIC_PROFILE, NONBOOK_NUMERIC_PROFILE
from collectors.okx.nonbook_archive import CsvProfile
from collectors.okx.nonbook_input import API_STATUS, layout, validate_ref
from collectors.okx.nonbook_t1 import require
from collectors.okx.nonbook_t1_capture import PROFILES
from collectors.okx.supplement_plan import START, END

MIB=1024**2
GROUPS={'/'.join(x) for x in [('1','SPOT','BETH-ETH'),('1','SPOT','ETH-USDT'),
    ('1','SWAP','ETH-USD'),('1','SWAP','ETH-USDT'),('1','FUTURES','ETH-USD'),
    ('1','OPTION','ETH-USD'),('2','FUTURES','ETH-USD'),('2','OPTION','ETH-USD')]}


def signature(path):
    stat=Path(path).stat()
    return [getattr(stat,key) for key in ('st_dev','st_ino','st_size','st_mtime_ns','st_ctime_ns')]


def local(root,relative):
    name=PurePosixPath(relative)
    require(isinstance(relative,str) and str(name)==relative and name.parts
        and not name.is_absolute() and '..' not in name.parts and '\\' not in relative,
        'A1_INVENTORY_RELATIVE_PATH')
    result=root/relative
    require(result.resolve()==result and result.is_file(),'A1_INVENTORY_PHYSICAL_FILE')
    return result


def bind(root,original,result,readiness,*,guard,metadata_cap=1024**3):
    """Caller's prerequisite is trusted n02_readiness.check(), not a row count.

    No completion assertions can create an accepted release. Returned metadata
    must itself be frozen by the separately authorized A1 launcher/registration.
    """
    require(readiness['status']=='N02_READY_TO_BIND_METADATA_NOT_ACCEPTANCE'
        and readiness['files']==248 and readiness['consumer_released'] is False,
        'A1_INVENTORY_REQUIRES_ACTUAL_CLEAN248')
    root=Path(root)
    require(root.is_absolute() and root.resolve()==root and root.is_dir()
        and type(metadata_cap) is int and 0<metadata_cap<=1024**3,'A1_INVENTORY_ROOT_CAP')
    tasks=original['tasks'];refs=result['files'];by_key={x['logical_file_key']:x for x in tasks}
    pilot=original['pilot_file_keys'];order=pilot+[x['logical_file_key'] for x in tasks if x['logical_file_key'] not in pilot]
    require(len(tasks)==len(by_key)==len(order)==len(refs)==248 and len(set(order))==248
        and len(pilot)==len(set(pilot))==8 and set(pilot)<=set(by_key)
        and [x['logical_file_key'] for x in refs]==order,'A1_INVENTORY_EXACT_ORDERED248')
    used=0;artifacts=[];groups={key:dict(files=0,rows=0,parts=0,parquet_bytes=0,
        raw_bytes=0,private_ledger_bytes=0) for key in GROUPS};selection={};inputs=set()
    def read(path):
        nonlocal used
        before=signature(path);require(before[2]<=4*MIB,'A1_INVENTORY_RECEIPT_CAP')
        used+=before[2];require(used<=metadata_cap,'A1_INVENTORY_METADATA_CAP');guard()
        raw=path.read_bytes();require(signature(path)==before and len(raw)==before[2],'A1_INVENTORY_METADATA_CHANGED')
        return json.loads(raw),hashlib.sha256(raw).hexdigest(),before
    for ref in refs:
        key=ref['logical_file_key'];task=by_key[key];group='/'.join(task[k] for k in ('module','inst_type','scope'))
        require(group in GROUPS and ref['conflicting_revisions']==0,'A1_INVENTORY_GROUP_REVISION')
        relative=ref['candidate_relative'];receipt=local(root,relative+'/candidate.json')
        require(relative not in inputs,'A1_INVENTORY_DUPLICATE_ARTIFACT');inputs.add(relative)
        report,pin,stamp=read(receipt)
        require(pin==ref['report_sha256'],'A1_INVENTORY_RECEIPT_PIN')
        layout(report)
        source=dict({k:task[k] for k in ('logical_file_key','filename','module','inst_type','scope','bucket_ms')},
            content_sha256=report['raw_sha256'])
        profile=CsvProfile(**dict(report['profile'],header=tuple(report['profile']['header']),columns=tuple(report['profile']['columns'])))
        require(report['source']==source and profile==PROFILES[task['module']]
            and profile.sha256==report['profile_sha256'] and report['status']!=API_STATUS
            and report['all_source_rows_validated'] is True and report['members']
            and all(x['crc_eof_checked'] is True for x in report['members'])
            and report['window']==dict(start_ms=START,end_ms=END)
            and report.get('numeric_profile',LEGACY_NUMERIC_PROFILE) in (LEGACY_NUMERIC_PROFILE,NONBOOK_NUMERIC_PROFILE)
            and report['consumer_released'] is False and report['raw_deleted']==0,
            'A1_INVENTORY_AUTHENTIC_SOURCE_PROFILE_EOF')
        require(ref['rows']==report['selected_rows'] and ref['parts']==len(report['parts'])
            and ref['duplicates']==report['same_value_duplicate_rows']
            and ref['conflicting_revisions']==report['conflicting_revision_rows']==0,
            'A1_INVENTORY_AUTHENTIC_COUNTS')
        artifact=dict(root=str(receipt.parent),relative=relative,report_sha256=pin,
            receipt_signature=stamp,group=group,rows=ref['rows'],parts=ref['parts'],
            raw_sha256=report['raw_sha256'],profile_sha256=report['profile_sha256'])
        total=0;paths=set()
        for part in report['parts']:
            validate_ref(report,part)
            require(part['path'] not in paths,'A1_INVENTORY_PART_BOUNDS_DUPLICATE')
            paths.add(part['path']);path=local(root,relative+'/'+part['path']);before=signature(path)
            require(before[2]==part['bytes'] and before[0]==stamp[0],'A1_INVENTORY_PART_SIZE_DEVICE')
            total+=part['rows'];groups[group]['parquet_bytes']+=part['bytes']
        require(total==ref['rows'],'A1_INVENTORY_PART_ROW_TOTAL')
        raw=local(root,'download/blobs/'+report['raw_sha256']+'.zip')
        ledger=local(root,relative+'/events.sqlite')
        require(raw.stat().st_size==report['raw_bytes']<=256*MIB
            and ledger.stat().st_size==report['private_ledger_bytes']<=2*1024**3,
            'A1_INVENTORY_RAW_LEDGER_SIZES')
        artifact.update(raw_signature=signature(raw),ledger_signature=signature(ledger))
        artifacts.append(artifact);facts=groups[group];facts['files']+=1
        facts['rows']+=ref['rows'];facts['parts']+=ref['parts'];facts['raw_bytes']+=report['raw_bytes']
        facts['private_ledger_bytes']+=report['private_ledger_bytes']
        # Keep <=9 ranked candidates from the largest real file per group.
        # One per group is mandatory; remaining8measurement slots are assigned
        # to the highest row-extrapolation factors, not tiny groups equally.
        rank=(ref['rows'],ref['parts'],key)
        if report['parts'] and (group not in selection or rank>selection[group]['rank']):
            ordered=sorted(report['parts'],key=lambda p:(p['rows'],p['bytes'],p['path']),reverse=True)
            candidates=[]
            for part in ordered[:9]:
                pick=dict(part)
                if 'row_group_rows' in part:
                    pick.update(row_group=0,sample_rows=part['row_group_rows'][0])
                candidates.append(pick)
            selection[group]=dict(rank=rank,artifact=dict(artifact),candidates=candidates)
    require(set(selection)==GROUPS and all(groups[k]['files']==31 for k in GROUPS),
        'A1_INVENTORY_31DAYS_ALL_EIGHT_GROUPS')
    for entry in selection.values():entry['parts']=[entry['candidates'][0]]
    while sum(len(x['parts']) for x in selection.values())<16:
        eligible=[key for key,entry in selection.items() if len(entry['parts'])<len(entry['candidates'])]
        if not eligible:break
        def score(key):
            entry=selection[key];count=len(entry['parts'])
            return groups[key]['rows']/(sum(p.get('sample_rows',p['rows']) for p in entry['parts'])
                +entry['candidates'][count].get('sample_rows',entry['candidates'][count]['rows'])),key
        chosen=selection[max(eligible,key=score)]
        chosen['parts'].append(chosen['candidates'][len(chosen['parts'])])
    count=sum(len(x['parts']) for x in selection.values())
    rows=sum(p.get('sample_rows',p['rows']) for x in selection.values() for p in x['parts'])
    require(count<=16 and rows<=65536,'A1_INVENTORY_PILOT_SUBCAP')
    for entry in selection.values():entry.pop('rank');entry.pop('candidates')
    return dict(status='AUTHENTIC_FINAL248_METADATA_ONLY_NOT_ACCEPTANCE',artifacts=artifacts,
        groups=groups,measurement=selection,measurement_parts=count,measurement_rows=rows,
        metadata_read_bytes=used,parquet_rows=sum(x['rows'] for x in groups.values()),
        parquet_parts=sum(x['parts'] for x in groups.values()),payload_read_bytes=0,
        source_accepted=False,consumer_released=False,raw_deleted=0)
