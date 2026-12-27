"""M3 explicit context over shared finite controller, no copied function globals.

Requires its separately committed post-quiescence context API and config. It
cannot register/start while the original M2 closure is still live/queued.
"""
import hashlib
import inspect
from pathlib import Path
import subprocess
import sys

from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import sha
from tools.okx_overnight import a1_combined_packet as p,a1_digest_control as shared


def _context(context):return p if context is None else context


def m2_unit_terminal(*,context=None):
    p=_context(context)
    raw=subprocess.check_output(['sudo','-n','systemctl','show',p.BASE_METADATA_CONTEXT.UNIT,
        '--property=Id,MainPID,ActiveState,SubState'],timeout=20)
    require(len(raw)<=4096,'M3_BOUNDED_M2_UNIT')
    value=dict(line.split('=',1) for line in raw.decode().splitlines())
    require(value['Id']==p.BASE_METADATA_CONTEXT.UNIT and value['MainPID']=='0'
        and value['ActiveState'] in ('inactive','failed'),'M3_WAIT_ACTUAL_M2_CONTROLLER_TERMINAL')
    return value


def metadata_inputs(*,context=None):
    # Existing routine authenticates the original NORM1 selection and stopped
    # DR3, NOT its failed data. Never read or open the retained original DB.
    p=_context(context)
    # The original M2 context owns the NORM/DR3 selection and its 1CPU/2GiB
    # profile. The explicitly supplied current context owns NEW prior costs.
    # Never recursively call this context's own pinned_metadata hook.
    items,_=shared.pinned_metadata(context=p.BASE_METADATA_CONTEXT)
    require(sha(p.M2_ROOT/'control/registration.json')==p.M2_REG
        and sha(p.M2_ROOT/'source.zip')==p.M2_ZIP
        and sha(p.M2_ROOT/'out/terminal.json')==p.M2_TERMINAL
        and sha(p.M2_ROOT/'completion.json')==p.M2_COMPLETION,
        'M3_EXACT_M2_REGISTRATION_ZIP_AND_FAILURE_PINS')
    documents={}
    for name in p.M2_FILES:
        path=p.M2_ROOT/name
        require(path.is_file() and not path.is_symlink() and path.resolve()==path
            and 0<path.stat().st_size<=512*1024,
            'M3_M2_BOUNDED_METADATA')
        raw=path.read_bytes();require(len(raw)<=512*1024,'M3_M2_METADATA_READ_BOUND')
        documents[name]=raw
    parsed={name:shared.shared.control_json(raw) for name,raw in documents.items()}
    actual=shared.shared.inspect_bounded(parsed['launch.json']['container_id'])
    qualified=p.stopped_m2(parsed['completion.json'],parsed['out/terminal.json'],parsed['launch.json'],actual,items)
    worker=parsed['control/worker-registration.json']
    require(worker['source_zip_sha256']==p.M2_ZIP and worker['selected']==items,
        'M3_ORIGINAL_M2_WORKER_SOURCE_AND_SELECTION')
    shared.profile(actual,worker,hashlib.sha256(documents['control/worker-registration.json']).hexdigest(),
        context=p.BASE_METADATA_CONTEXT)
    tests=parsed['out/tests.json']
    require(tests['passed'] is True and tests['skipped']==0 and tests['tests_run']==33
        and tests['codec_versions']=={'pyarrow':'20.0.0','duckdb':'1.5.5'},'M3_GENUINE_M2_NATIVE_TESTS')
    return items,dict(prior_costs=p.PRIOR,m2_qualified=qualified,m2_unit=m2_unit_terminal(context=p),
        m2_receipt_pins={name:hashlib.sha256(raw).hexdigest() for name,raw in documents.items()})


def verify_m2_inputs(reg,*,context=None):
    p=_context(context)
    pins=reg['retained']['m2_receipt_pins']
    require(set(pins)==set(p.M2_FILES),'M3_ALL_ORIGINAL_M2_METADATA_PINS')
    for name,pin in pins.items():require(sha(Path('/m2')/name)==pin,'M3_FIXED_M2_RECEIPT:'+name)
    parse=lambda name:shared.shared.control_json((Path('/m2')/name).read_bytes())
    require(pins['out/terminal.json']==p.M2_TERMINAL and pins['completion.json']==p.M2_COMPLETION,
        'M3_ORIGINAL_FAILED_M2_NOT_RELABELED')
    return p.stopped_m2(parse('completion.json'),parse('out/terminal.json'),parse('launch.json'),
        parse('actual-terminal.json'),reg['selected'])


def api_ready():
    # Source preparation cannot use a live M2 module that lacks context hooks.
    return all('context' in inspect.signature(getattr(shared,name)).parameters
        for name in ('source','packet','pinned_metadata','bindings','argv','profile','quiescent','register','run','inside'))


def register(*,context=None):
    require(api_ready(),'M3_POST_QUIESCENCE_SHARED_CONTEXT_REQUIRED')
    return shared.register(context=_context(context))


def run(pin,*,context=None):return shared.run(pin,context=_context(context))
def inside(pin,*,context=None):return shared.inside(pin,context=_context(context))


if __name__=='__main__':
    require(sys.argv[1:]==['--register-approved-goal'],'M3_EXACT_REGISTER_MODE')
    register()
