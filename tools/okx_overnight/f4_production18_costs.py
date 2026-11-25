"""Bounded physical proof -> original fourteen-term F4 remaining cost model.

No writes, provider calls, reservations or admission. Both real frozen native
profiles and the pinned full-density OLD receipts are mandatory. Missing
production bounds remain UNKNOWN; a small fixture never becomes a full OLD
scan, a receipt supplied by a caller, or an all-source completion promise.
"""
from collections import Counter
from decimal import Decimal, ROUND_CEILING
import hashlib
import io
import json
from pathlib import Path
import stat
import zipfile

from collectors.okx.catalog import strict_json
from collectors.okx.venue_bars import require
from collectors.okx.venue_journal import encoded
from tools.okx_overnight import f4_production18 as packet
from tools.okx_overnight import f_finish_f4_whole_fit as fit

MIB,GIB=1024**2,1024**3
MAX_PROOF_READ=32*MIB
OLD=packet.activation.RUN/'f4-whole-old-measure-20261118-v1'
SHADOW=packet.activation.RUN/'f4-whole-old-shadow-final-20261118-v1'
OLD_RESULT='ded348a129f58d0d71ce313ff703dac7b5f15983b3e5e02588f7f6236a460289'
OLD_INSPECT='da2aae5d1143b1fe120e1385896a64e1d6f97f285d6ff2acb88563c73d334d4a'
SHADOW_RECONCILIATION='515d00fcd4b845cf0d56969acee2f052eab830b4ca7c85f1521db97de3b7062f'
OLD_ZIP='2b66b20fbc8536dbe7de44b72535c3843dce3c039903498288da54d2c06b7247'


def sha(raw):return hashlib.sha256(raw).hexdigest()
def millis(value):return int((Decimal(str(value))*1000).to_integral_value(rounding=ROUND_CEILING))


class Proofs:
    """Allocation and aggregate IO limits are checked BEFORE reading bytes."""
    def __init__(self):self.used=0
    def read(self,path,maximum=4*MIB,*,expected=None,empty=False):
        path=Path(path);node=path.lstat()
        require(path.is_absolute() and path.resolve()==path and not path.is_symlink()
            and stat.S_ISREG(node.st_mode) and (empty or node.st_size>0)
            and node.st_size<=maximum and self.used+node.st_size<=MAX_PROOF_READ,
            'F4_COST_BOUNDED_PHYSICAL_PROOF_BEFORE_ALLOCATION')
        self.used+=node.st_size
        with path.open('rb') as stream:raw=stream.read(maximum+1)
        require(len(raw)==node.st_size and (expected is None or sha(raw)==expected),
            'F4_COST_FROZEN_PHYSICAL_PROOF_HASH')
        require(path.stat().st_ino==node.st_ino and path.stat().st_mtime_ns==node.st_mtime_ns,
            'F4_COST_PROOF_CANNOT_CHANGE_DURING_READ')
        return raw
    def doc(self,path,maximum=4*MIB,*,expected=None):
        raw=self.read(path,maximum,expected=expected);return strict_json(raw),sha(raw)


def _kernel(kernel,memory,*,readonly=True):
    require(kernel['uid']==kernel['euid']==1000 and kernel['interfaces']==['lo']
        and kernel['no_new_privileges']=='1' and kernel['root_readonly'] is readonly
        and all(kernel[k]=='0'*16 for k in ('capabilities_effective','capabilities_permitted','capabilities_bounding'))
        and kernel['cgroup']=={'cpu.max':'100000 100000','memory.max':str(memory),
            'memory.swap.max':'0','pids.max':'128','oom_kill':0},
        'F4_COST_ACTUAL_MATCHING_NATIVE_KERNEL_PROFILE')


def _inspect(value,memory,pin,folder=None):
    from tools.okx_overnight.f4_production18_native import IMAGE
    h=value['HostConfig'];s=value['State']
    require(value['Image']==IMAGE and value['RestartCount']==0 and s['Status']=='exited'
        and s['Pid']==s['ExitCode']==0 and not s['OOMKilled'] and not s['Error']
        and h['NanoCpus']==10**9 and h['Memory']==h['MemorySwap']==memory
        and h['ReadonlyRootfs'] and h['NetworkMode']=='none' and h['PidsLimit']==128
        and h['CapDrop']==['ALL'] and h['SecurityOpt']==['no-new-privileges']
        and h['CgroupParent']=='primus-build.slice' and h['RestartPolicy']['Name']=='no'
        and value['Config']['User']=='1000:1000', 'F4_COST_ACTUAL_MANAGER_TERMINAL_PROFILE')
    if folder is not None:
        require(len(value['Mounts'])==1 and value['Mounts'][0]['Source']==str(folder/'source.zip')
            and value['Mounts'][0]['Destination']=='/source.zip' and not value['Mounts'][0]['RW'],
            'F4_COST_ONLY_FROZEN_SOURCE_MOUNT_NO_CANONICAL')


def _native(proofs,config):
    profiles=config['native_profiles'];require(set(profiles)=={'finite','ongoing'},'F4_COST_TWO_NATIVE_PROFILES')
    records=[];files=None;inventory=None;pins=[]
    for name,memory in (('finite',2*GIB),('ongoing',GIB)):
        folder=Path(profiles[name]);cfg,cfgpin=proofs.doc(folder/'config.json')
        result,resultpin=proofs.doc(folder/'result.json',16*MIB)
        actual,actualpin=proofs.doc(folder/'inspect.json',2*MIB)
        raw=proofs.read(folder/'source.zip',expected=config['source_zip_sha256'])
        log=proofs.read(folder/'output.log')
        report=result['report'];params=cfg['params'];source=cfg['source_sha256']
        require(cfg['source_zip_sha256']==result['source_zip_sha256']==report['source_zip_sha256']==sha(raw)
            and result['status']=='PASS' and result['failure'] is None
            and report['status']=='FROZEN_NATIVE_PASS_NOT_COMMISSIONING'
            and report['tests_run']==params['expected_tests'] and report['failures']==report['errors']==report['skips']==0
            and report['expected_test_ids_sha256']==params['expected_test_ids_sha256']
            and report['provider_requests']==report['market_worker_starts']==0
            and report['canonical_mounted'] is False and params['memory_bytes']==memory,
            'F4_COST_REAL_FULL_FROZEN_NATIVE_PASS_BOTH_PROFILES')
        ids=params['expected_test_ids']
        require(type(ids) is list and len(ids)==params['expected_tests']
            and sha(json.dumps(ids,separators=(',',':')).encode())==params['expected_test_ids_sha256']
            and (inventory is None or inventory==ids) and (files is None or files==source),
            'F4_COST_EXACT_SAME_TEST_IDS_AND_SOURCE_MEMBERS_NOT_COUNTS_ALONE')
        with zipfile.ZipFile(io.BytesIO(raw)) as zipped:
            from tools.okx_overnight.f4r_context import expanded_cap
            members=zipped.namelist()
            require(len(members)==len(set(members)) and set(members)==set(source)
                and sum(v.file_size for v in zipped.infolist())<=expanded_cap(params.get('execution_context',''))
                and all(not Path(v).is_absolute() and '..' not in Path(v).parts and '\\' not in v for v in members),
                'F4_COST_EXACT_BOUNDED_NATIVE_SOURCE_CLOSURE')
            require(all(sha(zipped.read(v))==source[v] for v in members),'F4_COST_NATIVE_SOURCE_MEMBER_BYTES')
        _kernel(report['kernel'],memory);_inspect(actual,memory,sha(raw),folder)
        require(actual['Id']==result['container_id'] and report['cpu_seconds']<250
            and report['read_decode_bytes']<2*GIB and report['wall_seconds']<600,
            'F4_COST_NATIVE_PROOF_ACTUAL_TERMINAL_AND_RESOURCE_LIMITS')
        records.append(dict(result=result,report=report,log=log,test_ids=list(ids)));pins.append([cfgpin,resultpin,actualpin,sha(log)])
        files=source;inventory=ids
    return records,sha(encoded(pins)),files


def _old(proofs,manifest):
    density,_=proofs.doc(OLD/'native/native-result.json',expected=OLD_RESULT)
    actual,_=proofs.doc(OLD/'native-inspect.json',2*MIB,expected=OLD_INSPECT)
    require(sha(proofs.read(OLD/'source.zip'))==OLD_ZIP,'F4_COST_ORIGINAL_DENSITY_SOURCE_PIN')
    require(density['status']=='PASS_OLD_COST_ONLY' and density['failure'] is None
        and density['manifest_sha256']==manifest and density['source_zip_sha256']==OLD_ZIP,
        'F4_COST_ORIGINAL_FULL_DENSITY_SUBRECEIPT_NOT_FAILED_WHOLE_TERMINAL')
    _kernel(density['kernel'],2*GIB);_inspect(actual,2*GIB,OLD_ZIP)
    require(density['payload']['physical_venue_tails']==541 and density['payload']['native_plans']==556
        and density['payload']['core_profiles']==8 and density['payload']['liquidity_union']['old_events_preserved']==1361637,
        'F4_COST_FULL_OLD_DENSITY_NOT_TINY_GENERATED_INDEX')
    terminal,_=proofs.doc(OLD/'terminal.json',16*MIB)
    require(terminal['status']=='STOP_RETAINED' and terminal['reports']['native']==density
        and terminal['full_nonrefundable_debit']['cpu_millis']==180000,
        'F4_COST_FAILED_OLD_WHOLE_DEBIT_REMAINS_RETAINED_NOT_RELABELLED_PASS')
    reconciliation,_=proofs.doc(SHADOW/'old-cost-reconciliation.json',expected=SHADOW_RECONCILIATION)
    require(reconciliation['status']=='PASS_OLD_COST_RECONCILED_NOT_COMMISSIONING'
        and reconciliation['manifest_sha256']==manifest and reconciliation['original_debit_not_refunded'] is True
        and reconciliation['original_stop_terminal_retained'] is True,
        'F4_COST_EXACT_ORIGINAL_MANAGER_COST_RECONCILIATION')
    evidence={}
    for name,pin in reconciliation['evidence_sha256'].items():
        require(Path(name).name==name,'F4_COST_NO_ARBITRARY_RECONCILIATION_PATH')
        path=SHADOW/name
        if name=='terminal.json' and not path.exists():path=OLD/name
        evidence[name]=proofs.read(path,16*MIB if name=='terminal.json' else 4*MIB,expected=pin,empty=True)
    shadow=strict_json(evidence['shadow-result.json']);_kernel(shadow['kernel'],2*GIB,readonly=False)
    require(shadow['status']=='PASS_OLD_COST_ONLY' and shadow['failure'] is None
        and shadow['manifest_sha256']==manifest and shadow['read_decode_bytes']>=fit.SHADOW_READ,
        'F4_COST_ORIGINAL_FULL_OLD_SHADOW_NOT_CANDIDATE_ACCEPTANCE')
    journal=[strict_json(line) for line in evidence['actual-manager-journal.jsonl'].splitlines()]
    journal=[v for v in journal if v.get('UNIT')==reconciliation['unit'] and
        v.get('INVOCATION_ID')==reconciliation['invocation_id']]
    require(any(v.get('MESSAGE_ID')=='7ad2d189f7e94e70a38c781354912448' for v in journal)
        and any(v.get('MESSAGE_ID')=='ae8f7b866b0347b9af31fe1c80b127c0'
            and int(v['CPU_USAGE_NSEC'])==129946601000 for v in journal),
        'F4_COST_ORIGINAL_TRUSTED_MANAGER_SUCCESS_AND_CPU_NOT_FREEFORM_MESSAGE')
    return density,shadow


def _metrics(records,prefix,keys):
    values=[]
    for record in records:
        for line in record['log'].splitlines():
            if line.startswith(prefix+b' '):values.append(strict_json(line[len(prefix)+1:]))
    result={}
    for key in keys:
        found=[v for v in values if v.get('kind')==key]
        require(found,'F4_COST_EACH_MATCHING_NATIVE_MAXIMUM_REQUIRED_'+key)
        result[key]={field:max(Decimal(str(v[field])) for v in found)
            for field in ('cpu_seconds','rchar_bytes','wall_seconds')}
    return result


def _known(cpu=0,read=0,output=0,requests=0,response=0,wall=0,temp=0,*,pin):
    return dict(cost=dict(cpu_millis=cpu,read_bytes=read,output_bytes=output,
        requests=requests,response_bytes=response,wall_millis=wall,temp_peak_bytes=temp),
        qualified=True,evidence_sha256=pin)


def _priced(records,proof_pin,pins,density,shadow):
    """Remaining costs only. Prior PREP is already pending/debited, not free."""
    terms=fit.documented_subset(pins=pins)
    # Full PREP debit is independently retained by the original controller.
    terms['prep_and_matching_native']=_known(pin=proof_pin)
    measured=density['payload']['measured']
    terms['old_six_family_metadata']=_known(
        cpu=max(millis(4*fit.OLD_CPU),millis(4*sum(Decimal(str(v['cpu_seconds'])) for v in measured))),
        read=4*fit.OLD_READ,wall=millis(4*sum(Decimal(str(v['wall_seconds'])) for v in measured)),pin=OLD_RESULT)
    terms['full_old_shadow_hash_link']=_known(cpu=millis(2*fit.SHADOW_CPU),
        read=2*fit.SHADOW_READ,wall=millis(2*Decimal(str(shadow['wall_seconds']))),pin=SHADOW_RECONCILIATION)
    maxima=_metrics(records,b'F4_MAXIMUM_WINDOW',('minute','open_interest','daily'))
    weights={'minute':5,'open_interest':5,'daily':531}
    venue={f:2*sum(weights[k]*v[f] for k,v in maxima.items()) for f in ('cpu_seconds','rchar_bytes','wall_seconds')}
    terms['venue_maximum_native']=_known(cpu=max(millis(2*fit.VENUE_CPU),millis(venue['cpu_seconds'])),
        read=int(venue['rchar_bytes']),wall=millis(venue['wall_seconds']),pin=proof_pin)
    core=_metrics(records,b'F4_CORE_DENSITY',('index','funding','borrow','trades'))
    roles=Counter(index=1,funding=2,borrow=2,trades=3)
    # Original projector charges32MiB logical+24MiB decode PER changed role;
    # physical native rchar alone would omit this explicit mandatory reserve.
    terms['core_eight_roles_maximum_native']=_known(
        cpu=millis(2*sum(roles[k]*v['cpu_seconds'] for k,v in core.items())),
        read=2*sum(roles[k]*max(56*MIB,int(v['rchar_bytes'])) for k,v in core.items()),
        wall=millis(2*sum(roles[k]*v['wall_seconds'] for k,v in core.items())),pin=proof_pin)
    from tools.okx_overnight import f_finish_f4_rfq as rfq
    envelopes=[v for r in records for v in r['report']['rfq_forward_envelope_qualification']]
    require(len(envelopes)==4 and {v['shape'] for v in envelopes}=={'many-small','mixed-dense-metadata'},
        'F4_COST_BOTH_RFQ_GUARD_BOUNDARIES_IN_BOTH_PROFILES')
    for v in envelopes:
        bound=v['enforced_source_phase']
        require(.995*rfq.MAX_EXPANDED_BYTES<=v['projected_source_bytes']<=rfq.MAX_EXPANDED_BYTES
            and v['projected_source_rows']<=rfq.MAX_EXPANDED_ROWS
            and bound['cpu_limit_seconds']==rfq.PHASE_CPU_SECONDS and bound['read_limit_bytes']==rfq.PHASE_READ_BYTES
            and bound['cpu_seconds']<rfq.PHASE_CPU_SECONDS and bound['read_bytes']<=rfq.PHASE_READ_BYTES
            and bound['actual_process_and_cgroup'] is True and bound['includes_capture_writer_audit_stage'] is True
            and bound['common_union_included'] is False,'F4_COST_RFQ_ACTUAL_ENFORCED_FORWARD_PHASE_NOT_SAMPLE_EXTRAPOLATION')
    terms['rfq_64_pages_maximum_native']=_known(cpu=2*rfq.PHASE_CPU_SECONDS*1000,
        read=2*rfq.PHASE_READ_BYTES,wall=2*rfq.PHASE_CPU_SECONDS*1000,pin=proof_pin)
    from tools.okx_overnight.f4_production18_phase import CAPS
    ongoing=[v for r in records for v in r['report']['generated_ongoing_liquidity_qualification']]
    require(len(ongoing)==2,'F4_COST_REAL_ONGOING_ORIGINAL_NATIVE_PATH_IN_BOTH_PROFILES')
    for v in ongoing:
        b=v['nitro_source_phase']
        require(v['original_gets']==3 and v['new_finite_links']==0 and v['original_native_auditors'] is True
            and v['one_original_union'] is True and v['generated_graph_is_not_actual_host_commissioning'] is True
            and b['cadences']==['1m','1Dutc'] and b['cumulative_same_original_store'] is True
            and (b['cpu_limit_seconds'],b['read_limit_bytes'])==CAPS['nitro']
            and b['cpu_seconds']<CAPS['nitro'][0] and b['read_bytes']<=CAPS['nitro'][1]
            and b['actual_process_and_cgroup'] is True and b['common_union_included'] is False
            and b['includes_capture_writer_audit_stage'] is True,
            'F4_COST_SAME_STORE_BOTH_NITRO_CADENCES_ACTUAL_CUMULATIVE_BOUND_REQUIRED')
    terms['nitro_1m_daily_maximum_native']=_known(cpu=2*CAPS['nitro'][0]*1000,
        read=2*CAPS['nitro'][1],wall=2*CAPS['nitro'][0]*1000,pin=proof_pin)
    from tools.okx_overnight.f_finish_f4_cycle import CANDIDATE_BYTES,CANDIDATE_TEMP_BYTES
    require(CAPS['worker_old']==(float(fit.OLD_CPU),fit.OLD_READ),
        'F4_COST_COMMON_UNION_USES_ONE_OF_UNREDUCED_FOUR_OLD_SOURCE_BOUNDS')
    # This is NOT extrapolated zero OLD work. Worker freeze, allocator and
    # one common union share one cumulative exact OLD bound in Cycle, with
    # its512MiB initialized codec reserve included once. That full cost is
    # ALREADY retained four times above; adding it here again double counts.
    terms['candidate_delta_and_growth']=_known(output=2*CANDIDATE_BYTES,
        temp=2*CANDIDATE_TEMP_BYTES,pin=proof_pin)
    # This actual production condition ALREADY includes DECODE, so adding the
    # reserve again overprices12 installed probes by1.5GiB before margin.
    from tools.okx_overnight import f_finish_f4_consumer as user
    for name in ('three_environments_pre','three_environments_post'):
        # ActualUsers reserves4MiB per probe BEFORE creating its own folder;
        # these host-side logs/proofs live outside the native candidate root.
        terms[name]=_known(cpu=6*user.CPU*1000,read=6*user.READ,output=6*4*MIB,
            wall=6*user.WALL*1000,pin=proof_pin)
    # The exact Cycle source and matching cumulative-phase fixture must be
    # frozen in BOTH profiles below. Native samples are not full OLD scans.
    return terms


def _original_manifest(config,proofs):
    """Original unchanged physical bridge authentication, separate from pricing."""
    original_manifest=config['manifest_sha256']
    if packet.CONTEXT:
        from tools.okx_overnight import f4r_authority as recovery
        from tools.okx_overnight import f4_production18_bounds as bounds
        import sqlite3
        with sqlite3.connect((packet.activation.RUN/'budget.sqlite').as_uri()+'?mode=ro',uri=True) as db:
            authority,_=recovery.authority(db)
        from tools.okx_overnight import f4r_context
        root=(packet.activation.RUN/'f4-pin-contract-final-20261120-v1' if packet.CONTEXT['name']
            in (*f4r_context.GAP_CONTEXTS,*f4r_context.OFFLINE_CONTEXTS) else packet.ROOT)
        bridge,_=proofs.doc(root/'manifest-bridge.json',expected=authority['manifest_bridge_sha256'])
        full=packet.CONTEXT['name'] in (*f4r_context.UNIVERSE_CONTEXTS,*f4r_context.OFFLINE_CONTEXTS)
        current=proofs.read((root/'previous-read-manifest.json') if full else
            packet.activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json',expected=recovery.MANIFEST)
        require(bridge['approved_read_pin']==sha(current)==recovery.MANIFEST
            and bridge['approved_old_pin']==recovery.OLD_MANIFEST
            and bridge['old_1e1_bytes_recovered'] is False,'F4R_COST_EXACT_TRANSITIVE_READ_BRIDGE')
        reg,_=proofs.doc(packet.activation.RUN/'f4-stage-1/canary/registration.json',
            expected=recovery.OLD_REGISTRATION)
        origin,_=proofs.doc(packet.activation.RUN/'f4-shared/canonical-origin.json',
            expected=reg['canonical_origin_sha256'])
        # Authenticate physical payload locators/inodes/size/mtime and metadata
        # against the retained OLD basis, not against a newly invented receipt.
        bounds.origin_inodes(origin,packet.activation.PHYSICAL/'storage',recovery.OLD_MANIFEST,
            guard=lambda:None)
        original_manifest=recovery.OLD_MANIFEST
        if full:
            from tools.okx_overnight import f4full_origin
            f4full_origin.runtime_proof(packet.activation.PHYSICAL/'storage',packet.MANIFEST,
                guard=lambda:None,verify_current=True)
    return original_manifest


def build(config,*,include_transactions=False):
    """Return exactly {pins,terms,status}; NEVER writes qualified-costs.json."""
    require(type(include_transactions) is bool,'F4_COST_EXPLICIT_TRANSACTION_PROTOCOL')
    require(type(config) is dict and config.get('manifest_sha256')==packet.MANIFEST,
        'F4_COST_ORIGINAL_EXPLICIT_MANIFEST_REQUIRED')
    fit.digest(config.get('source_zip_sha256'));proofs=Proofs()
    records,pin,files=_native(proofs,config)
    original_manifest=_original_manifest(config,proofs)
    density,shadow=_old(proofs,original_manifest)
    pins=dict(source_sha256=config['source_zip_sha256'],manifest_sha256=config['manifest_sha256'],
        old_density_sha256=OLD_RESULT,old_shadow_sha256=SHADOW_RECONCILIATION,maximum_venue_sha256=pin)
    terms=_priced(records,pin,pins,density,shadow)
    # Additive helper may fill ONLY production-enforced host bounds after its
    # matching generated regression is in both exact frozen source closures.
    try:
        from tools.okx_overnight import f4_production18_bounds as bounds
    except ImportError:bounds=None
    if bounds is not None and hasattr(bounds,'qualified_terms'):
        require(all(name in files for name in ('tools/okx_overnight/f4_production18_bounds.py',
            'tests/test_okx_f4_production18_bounds.py','tools/okx_overnight/f4_production18_phase.py',
            'tests/test_okx_f4_production18_phase.py')),
            'F4_COST_EXACT_FORWARD_BOUND_SOURCE_AND_MATCHING_TESTS_IN_FROZEN_SUITE')
        additions=bounds.qualified_terms({'2g':records[0]['result'],'1g':records[1]['result']})
        allowed={'placement_acl_cas','controller_kernel_backoff','scheduled_wait_heartbeat_alert',
            'ongoing_integration_finalization','candidate_delta_and_growth','nitro_1m_daily_maximum_native'}
        require(type(additions) is dict and set(additions)<=allowed,'F4_COST_ONLY_EXACT_FORWARD_BOUND_TERMS')
        terms.update(additions)
        # Original wire, same-cycle admission cap and max native/RFQ envelopes
        # are in the SAME qualified closure. API errors stop; there is no
        # automatic wait/retry past Retry-After or renewed cycle allowance.
        from tools.okx_overnight.f_finish_f4_venue import MAX_CYCLE_GETS,NATIVE_RESPONSE_BYTES
        from tools.okx_overnight.n04_wire import MAX_RESPONSE
        require(MAX_CYCLE_GETS==675 and NATIVE_RESPONSE_BYTES==128*1024 and MAX_RESPONSE==2*MIB,
            'F4_COST_EXACT_PRODUCTION_WIRE_LIMITS')
        require('tools/okx_overnight/n04_wire.py' in files
            and 'tools/okx_overnight/f_finish_f4_venue.py' in files
            and 'tests/test_okx_overnight_n04_wire.py' in files,
            'F4_COST_BOTH_ORIGINAL_WIRE_AND_F4_FORWARD_CAPS_QUALIFIED')
        kernel=terms['controller_kernel_backoff']['cost']
        from tools.okx_overnight import f4r_context
        if packet.CONTEXT and packet.CONTEXT['name'] in f4r_context.GAP_CONTEXTS:
            # Fresh native watermark/grid verification belongs to the ONE
            # canary, inside675GET and the original cumulative wire wall.
            # Keep14 terms and fixed2x, price this new enforced CPU/read bound.
            kernel['cpu_millis']+=10000;kernel['read_bytes']+=16*MIB
        kernel['requests']+=2*MAX_CYCLE_GETS
        kernel['response_bytes']+=2*(64*(MAX_RESPONSE+1)+(MAX_CYCLE_GETS-64)*(NATIVE_RESPONSE_BYTES+1))
        from tools.okx_overnight.f4_production18_wire_wall import LIMIT_MS
        require(LIMIT_MS==1200000 and all(name in files for name in (
            'tools/okx_overnight/f4_production18_wire_wall.py',
            'tests/test_okx_f4_production18_wire_wall.py')),
            'F4_COST_SAME_CYCLE_CUMULATIVE_TRANSPORT_PACING_BOUND_QUALIFIED')
        kernel['wall_millis']+=2*LIMIT_MS
    if packet.CONTEXT:
        from tools.okx_overnight import f4r_context
        if packet.CONTEXT['name'] in (*f4r_context.UNIVERSE_CONTEXTS,*f4r_context.OFFLINE_CONTEXTS):
            from tools.okx_overnight import f4full_measure
            pins['matching_full_density_sha256']=f4full_measure.require_pair(config)
            if packet.CONTEXT['name'] in f4r_context.QUALIFIED_OLD_CONTEXTS:
                bound=f4full_measure.qualified_old_bound(config)
                terms['old_six_family_metadata']=_known(cpu=fit.OLD_FREEZES*bound['cpu_millis'],
                    read=fit.OLD_FREEZES*bound['read_bytes'],wall=fit.OLD_FREEZES*bound['wall_millis'],
                    pin=pins['matching_full_density_sha256'])
    unknown=any(not v['qualified'] or any(x is None for x in v['cost'].values()) for v in terms.values())
    result=dict(pins=pins,terms=terms,status='STOP_UNPRICED_OR_UNQUALIFIED' if unknown else
        'QUALIFIED_COSTS_NOT_ADMISSION')
    if include_transactions:
        required=('tools/okx_overnight/f4_transaction_costs.py',
            'tests/test_okx_f4_utc_admission.py',
            'tests/test_okx_f4_transaction_costs.py')
        require(all(name in files for name in required),
            'F4_COST_PHASE_ATTRIBUTION_NEEDS_BOTH_NEW_FROZEN_NATIVE_CLOSURES')
        require(all(any(test.startswith(prefix) for test in r['test_ids'])
            for r in records for prefix in ('tests.test_okx_f4_utc_admission.',
                'tests.test_okx_f4_transaction_costs.')),
            'F4_COST_PHASE_ATTRIBUTION_REGRESSIONS_MUST_ACTUALLY_RUN_IN_BOTH_PROFILES')
        from tools.okx_overnight.f4_transaction_costs import build as transactions
        from tools.okx_overnight import f4r_context
        result['transactions']=transactions(terms=terms,pins=pins,
            watermark=bool(packet.CONTEXT and packet.CONTEXT['name'] in f4r_context.GAP_CONTEXTS))
    return result


def authenticate_pins(config,pins):
    """FULL host boundary: exact six pins, fresh same-source density proof.

    The pure arithmetic helper also serves legacy five-pin callers; FULL
    production must never silently downgrade to that legacy contract.
    Manifest transition authentication remains at the existing host boundary.
    """
    fit._pins(pins)
    require(pins['source_sha256']==config['source_zip_sha256'],
        'F4_COST_EXACT_CURRENT_SOURCE_PIN')
    if packet.CONTEXT:
        from tools.okx_overnight import f4r_context,f4full_measure
        if packet.CONTEXT['name'] in (*f4r_context.UNIVERSE_CONTEXTS,*f4r_context.OFFLINE_CONTEXTS):
            require(set(pins)==set(fit.FULL_PINS),'F4_COST_FULL_SIX_PINS_NO_LEGACY_DOWNGRADE')
            require(pins['matching_full_density_sha256']==f4full_measure.require_pair(config),
                'F4_COST_AUTHENTICATED_SAME_SOURCE_MATCHING_PIN')
    return pins
