"""Actual F4 host publication composed from the ORIGINAL admitted cycle.

No CLI, new authority, reservation, GET, wheel build or updater activation.
Call only after original run_one under its SAME pending finite/day leases.
The collector observes actual Docker/kernel facts, native source audits were
executed by that exact frozen Cycle, and every installed-user unit is run and
observed here. Supplied green JSON/callbacks cannot replace those gates.
"""
from copy import deepcopy
from datetime import datetime,timezone
import hashlib
import io
from pathlib import Path
import pwd
import os
import time
import zipfile

from collectors.okx.catalog import strict_json
from collectors.okx.venue_bars import require
from storage_manifest import release_manifest_path
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json
from tools.okx_overnight import f_finish_f4_consumer as consumer
from tools.okx_overnight import f_finish_f4_profile as profile
from tools.okx_overnight import n03_acl
from tools.okx_overnight.f_finish_f4_host_cycle import authenticate
from tools.okx_overnight.f_finish_f4_placement import Placement
from tools.okx_overnight.f_finish_f4_shadow import Assembly
from tools.okx_overnight.f_finish_f4_user_host import ActualUsers,ENVIRONMENTS
from tools.okx_overnight.f_finish_f4_worker import bounded,pinned
from tools.okx_overnight.f4_production18_bounds import HostPhases

MIB=1024**2
ARTIFACT=dict(version='0.1.0rc13',
    path='crypto/okx/reader_qualification/version=v1/snapshot=20261115F3v1/'
        'primus_historical_market_data-0.1.0rc13-py3-none-any.whl',
    sha256='f72ffa72b836796caf444edbac4e082558fccee9ade22b0c94bf1467edcb8a20')
MEMBERS=('tools/okx_overnight/f_finish_f4_consumer.py','tools/okx_overnight/f_finish_f3y_probe.py')


def sources(raw,pin):
    from tools.okx_overnight.f4r_context import expanded_cap
    require(type(raw) is bytes and 0<len(raw)<=4*MIB
        and hashlib.sha256(raw).hexdigest()==consumer.pin(pin),'F4_PUBLISH_EXACT_ORIGINAL_SOURCE_ZIP')
    with zipfile.ZipFile(io.BytesIO(raw)) as archive:
        names=archive.namelist()
        require(len(names)==len(set(names)) and sum(i.file_size for i in archive.infolist())<=expanded_cap()
            and all(name in names for name in MEMBERS),'F4_PUBLISH_BOUNDED_FROZEN_PROBE_MEMBERS')
        values=[]
        for name in MEMBERS:
            info=archive.getinfo(name)
            require(0<info.file_size<=65536,'F4_PUBLISH_SMALL_FROZEN_UNIT_SOURCE')
            value=archive.read(info);require(len(value)==info.file_size,'F4_PUBLISH_MEMBER_SIZE')
            values.append(value)
    return tuple(values)


def parameters(document,*,mode,cycle,manifest_pin,canonical_pin,deadline,probe,original,accounts,
        ongoing_host=None,finite_host=None):
    """Pure explicit parameters; actual accounts are independently checked by runner."""
    require(mode in {'shadow','post'} and type(document) is dict
        and type(accounts) is list and len(accounts)==3,'F4_PUBLISH_EXACT_FINITE_QUERY_INPUTS')
    require(finite_host is None or type(finite_host) is ActualUsers and ongoing_host is None
        and finite_host.ongoing_host is None,'F4_PUBLISH_EXACT_TYPED_FINITE_HOST_NO_ONGOING_MIX')
    entries={v['dataset_id']:v for v in document['datasets']}
    require(len(entries)==len(document['datasets']) and set(consumer.IDS)<=set(entries),
        'F4_PUBLISH_ALL_SIX_PROVENANCE_PRESERVED')
    result=[]
    for account,(user,venv) in zip(accounts,ENVIRONMENTS):
        require(account['username']==user and account['venv']==venv,'F4_PUBLISH_FIXED_ACCOUNT_ORDER')
        p=dict(**deepcopy(account),mode=mode,cycle=cycle,manifest_sha256=manifest_pin,
            canonical_manifest_sha256=canonical_pin,deadline_epoch=deadline,
            probe_source_sha256=hashlib.sha256(probe).hexdigest(),
            authenticator_sha256=hashlib.sha256(original).hexdigest(),
            artifact_reference=deepcopy(ARTIFACT),
            references={d:deepcopy(entries[d]['release_index_reference']) for d in consumer.IDS},
            reader_artifact_references={d:deepcopy(entries[d]['reader_artifact_reference']) for d in consumer.IDS})
        if ongoing_host is not None:
            from tools.okx_overnight.f_finish_f4_ongoing_host import OngoingHost
            require(type(ongoing_host) is OngoingHost and cycle == ongoing_host.work.cycle
                and deadline == ongoing_host.work.deadline_ms/1000,
                'F4_PUBLISH_EXACT_TYPED_ONGOING_WORK_CLOCK')
            p['ongoing_work']=ongoing_host.query_authority()
        elif finite_host is not None:
            finite_work=finite_host.finite_query_authority(cycle=cycle,deadline=deadline)
            if finite_work is not None:p['finite_work']=finite_work
        consumer.config(p,now=time.time());result.append(p)
    return result


def cross_view(shadow,post):
    """Compare ACTUAL runner outputs only after both complete; no green receipt grant."""
    require(type(shadow) is type(post) is list and len(shadow)==len(post)==3,
        'F4_PUBLISH_THREE_ACTUAL_SHADOW_AND_POST')
    for before,after in zip(shadow,post):
        require((before['username'],before['venv'])==(after['username'],after['venv'])
            and before['installed_code_sha256']==after['installed_code_sha256']
            and before['codec_versions']==after['codec_versions']
            and before['manifest_sha256']==after['manifest_sha256']
            and [(v['dataset_id'],v['request'],v['sha256']) for v in before['results']]
                ==[(v['dataset_id'],v['request'],v['sha256']) for v in after['results']],
            'F4_PUBLISH_ACTUAL_SHADOW_POST_EXACT_QUERY_AND_CODE')
        require([v.get('gap_coverage') for v in before['results']]
            ==[v.get('gap_coverage') for v in after['results']],
            'F4_PUBLISH_ACTUAL_SHADOW_POST_GAP_COVERAGE_IDENTICAL')


def publish(folder,*,source,command,registration_pin,db=None,shared=None,guard,charge,
        ongoing_host=None,external_charge=None):
    """Real gate -> shadow -> inactive placement -> users -> CAS -> post users.

    No retry/rollback on any failure. All inactive output/proposed manifests,
    actual user logs, original inventory and partial CAS evidence are retained.
    Caller owns inclusive CPU/read/decode/allocation and BOTH work settlement.
    guard checks resources/leases/health, not an automatically repinned latest
    manifest: original manifest/own-CAS checks are explicit below and in the
    original Placement transaction. No third-party manifest is ever adopted.
    """
    if ongoing_host is None:
        terminal=authenticate(folder,source=source,command=command,registration_pin=registration_pin,
            db=db,shared=shared,guard=guard,charge=charge)
    else:
        from tools.okx_overnight.f_finish_f4_ongoing_host import OngoingHost
        require(type(ongoing_host) is OngoingHost and db is None
            and shared is ongoing_host.admission.shared
            and Path(folder) == ongoing_host.folder and Path(source) == ongoing_host.source
            and command == ongoing_host.command and registration_pin == ongoing_host.registration_pin,
            'F4_PUBLISH_DISTINCT_ACTUAL_ONGOING_CONTEXT_NOT_FINITE_AUTHORITY')
        terminal=ongoing_host.authenticate()
    folder=Path(folder);storage=Path(profile.PHYSICAL)/'storage'
    bounds=HostPhases(guard=guard,charge=charge)
    reg=strict_json(pinned(folder/'registration.json',registration_pin))
    # Host output MUST be a sibling, never inside the worker/source root.
    work=folder.parent/(('host-'+reg['mode']) if ongoing_host is None else ('host-'+reg['cycle_sha256']))
    require(not work.exists() and not work.is_symlink(),'F4_PUBLISH_ONE_NEW_HOST_TRANSACTION_NO_RETRY')
    charge('output_bytes',MIB);work.mkdir(mode=0o700)
    for name in ('assembly','placement','users'):(work/name).mkdir(mode=0o700)
    raw=pinned(Path(source),reg['source_zip_sha256'],4*MIB);charge('read_bytes',len(raw))
    probe,original=sources(raw,reg['source_zip_sha256'])
    shadow=work/'reader-shadow';result_pin=terminal['receipt_sha256']['result.json']
    with bounds.phase('assembly') as phase:
        with Assembly(storage,folder,work/'assembly',cycle=reg['cycle_sha256'],
                manifest_sha256=reg['manifest_sha256'],result_sha256=result_pin,
                registration_sha256=registration_pin,source_zip_sha256=reg['source_zip_sha256'],
                guard=phase.guard,charge=phase.charge,ongoing_host=ongoing_host) as assembly:
            assembly.register();report=assembly.stage(shadow,stamp=datetime.now(timezone.utc).isoformat())
    exclusive_json(work/'assembly-report.json',report)
    inventory=work/'assembly/inventory.sqlite'
    raw=bounded(inventory,128*MIB);charge('read_bytes',len(raw));inventory_pin=hashlib.sha256(raw).hexdigest()
    proposed=work/'proposed-manifest.json';raw=pinned(release_manifest_path(shadow),report['manifest_sha256'],4*MIB)
    charge('read_bytes',len(raw));charge('output_bytes',len(raw));exclusive_bytes(proposed,raw)
    document=strict_json(raw)
    accounts=[]
    for user,venv in ENVIRONMENTS:
        account=pwd.getpwnam(user)
        accounts.append(dict(username=user,uid=account.pw_uid,gid=account.pw_gid,
            groups=sorted(set(os.getgrouplist(user,account.pw_gid))),venv=venv))
    authority = (dict(db=db,activation=reg['activation_binding'],token=reg['finite_token'])
        if ongoing_host is None else dict(ongoing_host=ongoing_host))
    units=ActualUsers(work/'users',**authority,
        source_zip_sha256=reg['source_zip_sha256'],guard=guard,charge=charge,
        external_charge=external_charge)
    with bounds.context('placement',lambda phase:Placement(storage,shadow,work/'placement',
            cycle=reg['cycle_sha256'],report=report,inventory_path=inventory,
            inventory_sha256=inventory_pin,guard=phase.guard,charge=phase.charge)) as place:
        placement=bounds.call('placement',place.place);exclusive_json(work/'inactive-placement.json',placement)
        # New qualification mount destinations ONLY. Root's private namespace
        # binds canonical + this exact proposed file; no researcher receives
        # traversal into private state. The file needs its own native r-- ACL.
        base=storage/'crypto/okx/reader_qualification'
        require(base.resolve()==base and base.is_dir(),'F4_PUBLISH_EXISTING_PUBLIC_QUALIFICATION_PARENT')
        alias=base/('f4-'+reg['cycle_sha256'])
        require(not alias.exists() and not alias.is_symlink(),'F4_PUBLISH_NEW_EXACT_SHADOW_ALIAS')
        alias.mkdir(mode=0o700);(alias/'_reader_shadow').mkdir(mode=0o700)
        for path in (alias,alias/'_reader_shadow',proposed):n03_acl.grant_read(path,guard=guard)
        def params(mode,canonical_pin):
            return parameters(document,mode=mode,cycle=reg['cycle_sha256'],
                manifest_pin=report['manifest_sha256'],canonical_pin=canonical_pin,
                deadline=reg['deadline_epoch'] if ongoing_host is None else ongoing_host.work.deadline_ms/1000,
                probe=probe,original=original,accounts=accounts,ongoing_host=ongoing_host,
                finite_host=units if ongoing_host is None else None)
        before=units.three(params('shadow',reg['manifest_sha256']),probe,original,proposed_path=proposed)
        bounds.call('placement',place.unchanged)
        cas=bounds.call('placement',place.commit);exclusive_json(work/'cas-readback.json',cas)
        after=units.three(params('post',report['manifest_sha256']),probe,original)
        cross_view(before,after);bounds.call('placement',place.unchanged)
    receipt=dict(status='F4_ACTUAL_SIX_FAMILY_CYCLE_PUBLICATION_AND_THREE_ENV_PASS',
        container_id=terminal['container_id'],cycle=reg['cycle_sha256'],mode=reg['mode'],
        source_zip_sha256=reg['source_zip_sha256'],previous_manifest_sha256=reg['manifest_sha256'],
        manifest_sha256=report['manifest_sha256'],changed=cas['changed'],
        original_native_source_cycle_authenticated=True,actual_three_environments_pre_and_post_passed=True,
        accepted_frontier_advanced=cas['changed'],consumer_released=True,updater_commissioned=False,
        shared_work_settlement_required=True,
        **(dict(whole_f4_settlement_required=True) if ongoing_host is None else
            dict(ongoing_day_work_token=ongoing_host.work.token,
                commissioning_certificate_sha256=ongoing_host.work.certificate_sha256)))
    guard();exclusive_json(work/'cycle-publication.json',receipt)
    return receipt
