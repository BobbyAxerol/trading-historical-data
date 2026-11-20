"""Protected pre-Work metadata anchors, never a canonical-manifest writer.

Root serializes transitions with the original ledger and foreman locks.
Readers authenticate immutable bytes; they never follow an external latest.
Own publications still require the original accepted-frontier CAS protocol.
"""
from pathlib import Path
from tools.okx_overnight import f4full_manifest as metadata
from tools.okx_overnight.f_finish_budget import encoded, require, digest

SCHEMA='HMD_F4FULL_PROTECTED_METADATA_ANCHOR_V1'
MAX_CHAIN=64


def enabled():
    import os
    from tools.okx_overnight import f4r_context as context
    return os.environ.get(context.KEY) in context.UNIVERSE_CONTEXTS


def object_path(root,pin,kind):
    digest(pin);require(kind in {'manifest','json'},'F4FULL_ANCHOR_OBJECT_KIND')
    return Path(root)/'metadata'/(pin+'.'+kind)


def genesis(config):
    return metadata.sha(encoded([SCHEMA,config['manifest_sha256'],config['accepted_control_sha256']]))


def _binding(config):
    from tools.okx_overnight.f_finish_f4_meter import binding
    return binding(config['activation_binding'],config['scope_sha256'])


def verify(root,chain,config,*,read,depth=0,_budget=None):
    """Bounded immutable graph verification in root or a RO user namespace."""
    require(enabled() and depth<MAX_CHAIN,'F4FULL_ANCHOR_CONTEXT_AND_CHAIN_CAP')
    if _budget is None:_budget=[0]
    original_read=read
    def bounded_read(path,cap):
        raw=original_read(path,cap);_budget[0]+=len(raw)
        require(_budget[0]<=16*1024**2,'F4FULL_ANCHOR_ENTIRE_GRAPH_READ_CAP')
        return raw
    read=bounded_read
    from tools.okx_overnight.f4_production18_protocol import checked_frontier
    checked_frontier(chain,config)
    pin=chain['current_manifest_sha256']
    raw=read(object_path(root,pin,'manifest'),metadata.MAX_BYTES)
    require(metadata.sha(raw)==pin,'F4FULL_ANCHOR_EXACT_CURRENT_BYTES')
    metadata.strict(raw)
    head=chain.get('metadata_anchor_sha256')
    if head is None:
        require(chain['previous_cycle'] is not None or pin==config['manifest_sha256'],
            'F4FULL_ANCHOR_SEED_NO_EXTERNAL_LATEST')
        return raw
    receipt_raw=read(object_path(root,head,'json'),65536)
    require(metadata.sha(receipt_raw)==head,'F4FULL_ANCHOR_IMMUTABLE_RECEIPT_HASH')
    import json
    receipt=json.loads(receipt_raw,object_pairs_hook=metadata._pairs,
        parse_constant=metadata._constant)
    require(type(receipt) is dict and set(receipt)=={'schema','checkpoint',
        'accepted_control_sha256','frontier_before','frontier_before_sha256'}
        and receipt['schema']==SCHEMA
        and receipt['accepted_control_sha256']==config['accepted_control_sha256'],
        'F4FULL_ANCHOR_EXACT_RECEIPT_CONTROL_BINDING')
    before=receipt['frontier_before'];checked_frontier(before,config)
    require(metadata.sha(encoded(before))==receipt['frontier_before_sha256'],
        'F4FULL_ANCHOR_COMPLETE_PREDECESSOR_FRONTIER')
    checkpoint=receipt['checkpoint']
    require(type(checkpoint) is dict and type(checkpoint.get('diff')) is dict,
        'F4FULL_ANCHOR_FULL_CHECKPOINT_REQUIRED')
    diff=checkpoint['diff'];old_pin,new_pin=diff.get('old_sha256'),diff.get('new_sha256')
    digest(old_pin);digest(new_pin)
    require(old_pin==before['current_manifest_sha256'],'F4FULL_ANCHOR_NO_UNRELATED_OLD_MANIFEST')
    old=read(object_path(root,old_pin,'manifest'),metadata.MAX_BYTES)
    new=read(object_path(root,new_pin,'manifest'),metadata.MAX_BYTES)
    expected=metadata.checkpoint_receipt(metadata.compare(old,new,old_pin=old_pin,new_pin=new_pin),
        source_sha256=config['source_zip_sha256'],binding=_binding(config),
        verified_ms=checkpoint.get('verified_ms'),pending_work=0,work_started=False,
        previous_receipt_sha256=before.get('metadata_anchor_sha256') or genesis(config))
    require(encoded(checkpoint)==encoded(expected),'F4FULL_ANCHOR_NO_CALLER_BOOLEAN_OR_PARTIAL_DIFF')
    if chain['previous_cycle']==before['previous_cycle']:
        require(chain==dict(before,current_manifest_sha256=new_pin,metadata_anchor_sha256=head),
            'F4FULL_ANCHOR_ONLY_READ_ANCHOR_ADVANCES_NO_CURSOR_PUBLICATION')
        verify(root,before,config,read=original_read,depth=depth+1,_budget=_budget)
    else:
        require(chain['previous_cycle'] is not None,
            'F4FULL_ANCHOR_OWN_CAS_CANNOT_RETURN_TO_INITIAL_SEED')
    return raw


def transition(root,chain,config,canonical_raw,*,read,put,clean,now_ms):
    """Prepare immutable evidence; caller atomically CASes root frontier.

    clean() independently checks the original locked ledger, before evidence
    and before return. Caller rechecks canonical bytes/frontier under lock.
    Incomplete evidence remains immutable and grants no retry or new Work.
    """
    old=verify(root,chain,config,read=read);new_pin=metadata.sha(canonical_raw)
    require(new_pin!=chain['current_manifest_sha256'],'F4FULL_ANCHOR_TRANSITION_NOT_EQUAL')
    require(clean() is True,'F4FULL_ANCHOR_NO_PENDING_WORK_OR_ACCOUNTING_STOP')
    diff=metadata.compare(old,canonical_raw,old_pin=chain['current_manifest_sha256'],new_pin=new_pin)
    checkpoint=metadata.checkpoint_receipt(diff,source_sha256=config['source_zip_sha256'],
        binding=_binding(config),verified_ms=now_ms,pending_work=0,work_started=False,
        previous_receipt_sha256=chain.get('metadata_anchor_sha256') or genesis(config))
    receipt=dict(schema=SCHEMA,checkpoint=checkpoint,
        accepted_control_sha256=config['accepted_control_sha256'],frontier_before=dict(chain),
        frontier_before_sha256=metadata.sha(encoded(chain)))
    raw=encoded(receipt);head=metadata.sha(raw)
    require(len(raw)<=65536,'F4FULL_ANCHOR_BOUNDED_RECEIPT')
    put(object_path(root,new_pin,'manifest'),canonical_raw)
    put(object_path(root,head,'json'),raw)
    require(clean() is True,'F4FULL_ANCHOR_WORK_CANNOT_START_DURING_TRANSITION')
    after=dict(chain,current_manifest_sha256=new_pin,metadata_anchor_sha256=head)
    verify(root,after,config,read=read)
    return after
