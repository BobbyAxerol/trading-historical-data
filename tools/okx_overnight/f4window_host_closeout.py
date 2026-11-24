"""Owner-approved host-only successor; the 495-file worker stays unchanged.

This file is outside the qualified ZIP. The failed calendar intent/STOP stay
immutable. Exactly one closeout and three previously unstarted host actions
use their existing full uppers; none grants a new worker, GET or retry.
"""
import ast
import contextlib
import copy
import hashlib
import io
import json
import os
from pathlib import Path
import resource
import runpy
import signal
import sys
import time

from tools.okx_overnight import f4calendar_window as a, f4r_context as c, f_finish_budget as f
from tools.okx_overnight import f4rewindow_control as common
from tools.okx_overnight.authority import exclusive_bytes, exclusive_json
from tools.okx_overnight.f4window_control import forecast

MODULE = 'tools/okx_overnight/f4window_host_closeout.py'
TEST = 'tests/test_okx_f4window_host_closeout.py'
ZIP = 'b03bf1b632a5c6bd6c5051847bb32c5b395e3fada2a680accdd19e91272a10ef'
IDS = '316647db458d8ee9c5919114e5e3daa99db27db64a84b225cdede8748eed2d32'
PINS = {
    'STOP.json': 'bb7834b747fc82a10ade56a6db401db1518d3d064d178f63e040fc24fbbe0282',
    'action-calendar-intent.json': '9f4d16959c9ad19a697d0b78f40e248de7b59dbcf5fd93356416011f4dce55e2',
    'action-calendar-result.json': '19fa0b0b6ad8bc5f20526557621246e6aeeedc0bfe058a6289258deef1f04e57',
    'native-110-2g/result.json': 'ca7f144fe65b02a1284e1a4f3ed1e7ff2985dcb8e80be39a7360efc627131128',
    'native-111-1g/result.json': 'a2a1479c8d556a87a48809659ab423222e2639f0db41f528a12e5a1a47861c10',
    'full-density-clock-corrected/finite/terminal.json': 'e718aa298208c233c792ad988ad50030b9676e692288c4bb1865c256ae2d9b82',
    'full-density-clock-corrected/ongoing/terminal.json': '1d60b272765d0cf045ce29e40a56a49fa137ae194f83b111de06d435a2bc45ba',
    'precreate-rewindow/terminal.json': '50bb9ada52f7a8d443f1379e3c06ffb12432e9357aa1db5a378fa267ea2fa48e',
}
NEXT = ('renewal_config', 'renewal', 'whole_fit_prepare')
APPROVAL = 'Duyệt chốt nhé — one host-only closeout inside the unused original closeout allowance'


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def check_pins(root, pins=PINS):
    for relative, pin in pins.items():
        f.require(sha(common.read(root / relative)) == pin,
                  'F4HOST_EXACT_RETAINED_FAILURE_AND_ACTUAL_PROOFS')


def checked_ast(old, new):
    """Only the single incorrect API name may differ in calendar's AST."""
    old = copy.deepcopy(old)
    matches = [node for node in ast.walk(old) if isinstance(node, ast.Call)
               and isinstance(node.func, ast.Attribute)
               and isinstance(node.func.value, ast.Name)
               and node.func.value.id == 'ctl' and node.func.attr == 'now']
    f.require(len(matches) == 1, 'F4HOST_EXACT_ONE_TIME_API_CORRECTION')
    matches[0].func.attr = 'now_ms'
    f.require(ast.dump(old, include_attributes=False) == ast.dump(new, include_attributes=False),
              'F4HOST_ONLY_NOW_TO_NOW_MS_NO_OTHER_CALENDAR_CHANGE')


def calendar():
    from tools.okx_overnight import f4_production18_control as ctl,f4full_pricing as price,f4r_stop,n04_budget as daily
    from tools.okx_overnight.f4_host_profile import enforce
    enforce();resource.setrlimit(resource.RLIMIT_CPU,(55,60));signal.alarm(180)
    cfg=ctl.qualified_source()
    config=dict(manifest_sha256=a.MANIFEST,source_zip_sha256=cfg['source_zip_sha256'],
        native_profiles=ctl.native_profile_paths(ctl.ROOT))
    prices=price.build(config,policy=a)
    shared=daily.read_status(ctl.SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
        policy_digest=f4r_stop.SHARED_POLICY,now_ms=ctl.now_ms())
    packed=forecast(prices,shared)
    exclusive_json(ctl.ROOT/'pre-renewal-qualified-prices.json',prices)
    exclusive_json(ctl.ROOT/'pre-renewal-calendar.json',packed)
    signal.alarm(0);print(json.dumps(dict(status='QUALIFIED_CALENDAR_AND_WINDOW_PASS_BEFORE_RENEWAL')))


def committed():
    repo = Path('/srv/primus/src/historical-market-data')
    head = common.call(['git', 'rev-parse', 'HEAD']).decode().strip()
    pins = {}
    for name in (MODULE, TEST):
        raw = common.read(repo / name)
        f.require(common.call(['git', 'show', head + ':' + name]) == raw,
                  'F4HOST_SEPARATELY_COMMITTED_HOST_SOURCE')
        pins[name] = sha(raw)
    old = ast.parse(common.read(repo / 'tools/okx_overnight/f4window_control.py'))
    new = ast.parse(common.read(repo / MODULE))
    function = lambda tree: next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == 'calendar')
    checked_ast(function(old), function(new))
    from tools.okx_overnight import f4_production18_control as ctl
    f.require(callable(ctl.now_ms) and not hasattr(ctl, 'now'), 'F4HOST_ACTUAL_API_NOT_MONKEYPATCHED')
    return dict(commit=head, source_sha256=pins)


def selected_root():
    f.require(os.getuid() == os.geteuid() == 1000
              and os.environ.get(c.KEY) == c.WINDOW_CORRECTED_NAME
              and os.environ.get('PRIMUS_HMD_F4_HOST_CLOSEOUT_APPROVED') == 'approved'
              and os.environ.get('PRIMUS_HMD_F4_REWINDOW_APPROVED') == 'approved'
              and os.environ.get('PRIMUS_HMD_F4_COMMISSIONING_APPROVED') == 'approved',
              'F4HOST_EXACT_OWNER_CONTEXT')
    a.clock(time.time())
    root = c.context()['root']
    f.require(common.doc(root / 'action-plan.json') == a.plan(), 'F4HOST_ORIGINAL_PLAN_UNCHANGED')
    check_pins(root)
    return root


def full_proof(root):
    """Re-use, authenticate, never recreate the actual native/matching proofs."""
    from tools.okx_overnight import f4_production18_control as ctl, f4full_measure
    from tools.okx_overnight.f4_m5_precreate import require_pass
    cfg = ctl.qualified_source()
    f.require(cfg['source_zip_sha256'] == ZIP and len(cfg['source_sha256']) == 495
              and cfg['params']['expected_tests'] == 1374
              and cfg['params']['expected_test_ids_sha256'] == IDS
              and MODULE not in cfg['source_sha256'] and TEST not in cfg['source_sha256'],
              'F4HOST_UNCHANGED_495_MEMBER_FULL_1374_TEST_CLOSURE')
    pair = f4full_measure.require_pair(dict(source_zip_sha256=ZIP,
                                           native_profiles=ctl.native_profile_paths(root)))
    actuals = {}
    for profile in ('finite', 'ongoing'):
        folder = root / 'full-density-clock-corrected' / profile
        old = common.doc(folder / 'inspect.json')
        actual = json.loads(common.call(['sudo', '-n', 'docker', 'inspect', old['Id']]))[0]
        f.require(actual['Id'] == old['Id'] and actual['Image'] == old['Image']
                  and actual['State']['Status'] == 'exited'
                  and actual['State']['Pid'] == actual['State']['ExitCode'] == 0
                  and not actual['State']['OOMKilled'] and actual['RestartCount'] == 0
                  and actual['HostConfig'] == old['HostConfig'], 'F4HOST_ACTUAL_MATCHING_TERMINALS')
        actuals[profile] = actual['Id']
    created = require_pass(ZIP)
    f.require(created['container_id'] == 'fb2b0589c054d08ea626aacf4601d00218968af3b5529b5aa82349397c0e1ec9',
              'F4HOST_EXACT_ACTUAL_CREATE_NO_START')
    for name in common.ORDER[:common.ORDER.index('calendar')]:
        f.require(common.doc(root / ('action-' + name + '-result.json'))['status'] == 'PASS',
                  'F4HOST_ALL_PREDECESSORS_PASS_BEFORE_EXACT_CALENDAR_FAILURE')
    return dict(source_zip_sha256=ZIP, members=495, tests=1374, matching_sha256=pair,
                matching_actual_containers=actuals, create=created, retained_pins=PINS)


def folder(root):
    return root / 'host-calendar-closeout'


def check_order(name, completed, intents):
    f.require(name in NEXT and completed == list(NEXT[:NEXT.index(name)])
              and intents == completed, 'F4HOST_ONLY_ORDERED_UNSTARTED_ACTION_NO_RETRY')


def successor(root):
    source = committed()
    base = folder(root)
    intent = common.doc(base / 'intent.json')
    value = common.doc(base / 'result.json')
    f.require(value['status'] == 'PASS_HOST_ONLY_CALENDAR_SUCCESSOR'
              and value['intent_sha256'] == sha(common.read(base / 'intent.json'))
              and intent['source']['source_sha256'] == source['source_sha256']
              and value['retained_pins'] == PINS and value['source_zip_sha256'] == ZIP
              and not (base / 'STOP.json').exists(), 'F4HOST_AUTHENTIC_SINGLE_PASS_SUCCESSOR')
    for name in ('pre-renewal-qualified-prices.json', 'pre-renewal-calendar.json'):
        f.require(sha(common.read(root / name)) == value['calendar_pins'][name],
                  'F4HOST_AUTHENTIC_PRE_RENEWAL_FULL_CALENDAR_LIFETIME')
    return source, sha(common.read(base / 'result.json'))


def post(root, name):
    source, pin = successor(root)
    base = folder(root)
    completed, intents = [], []
    for action in NEXT:
        f.require(not (root / ('action-' + action + '-intent.json')).exists(),
                  'F4HOST_ORIGINAL_FUTURE_INTENTS_MUST_BE_UNSTARTED')
        if (base / ('action-' + action + '-intent.json')).exists():
            intents.append(action)
            value = common.doc(base / ('action-' + action + '-result.json'))
            f.require(value['status'] == 'PASS', 'F4HOST_NO_CONTINUATION_AFTER_FAILED_SUCCESSOR')
            completed.append(action)
    check_order(name, completed, intents)
    f.require(not c.context()['stage'].exists(), 'F4HOST_NO_STAGE_BEFORE_WHOLE_ADMISSION')
    upper = a.plan()['actions'][name]
    stamp = int(time.time() * 1000)
    f.require(stamp + upper['wall_seconds'] * 1000 < a.PREP_END * 1000,
              'F4HOST_ORIGINAL_PER_ACTION_CLOCK')
    value = dict(name=name, upper=upper, command=list(common.command(name)),
                 started_ms=stamp, source=source, successor_sha256=pin,
                 accounting_basis='ORIGINAL_FULL_UPPER_RETAINED_NO_REFUND')
    exclusive_json(base / ('action-' + name + '-intent.json'), value)
    return value


def metered(root, name, posted, function):
    from tools.okx_overnight.f4prep_closeout_action import own_cpu
    from tools.okx_overnight.a1_meter import allocation, process_io
    base = folder(root)
    cpu, reads, start = own_cpu(), process_io()['rchar'], time.monotonic()
    status, message, error_type = 'PASS', None, None
    try:
        function()
    except BaseException as error:
        status, message, error_type = 'STOP_RETAINED', str(error)[:2048], type(error).__name__
        raise
    finally:
        used_cpu, used_read = own_cpu() - cpu, process_io()['rchar'] - reads
        physical = sum(allocation(path)['allocated_bytes'] for path in a.prep_roots() if path.exists())
        upper = posted['upper']
        if not (0 <= used_cpu <= upper['cpu_millis'] * 1000
                and 0 <= used_read <= upper['read_bytes']
                and time.monotonic() - start <= upper['wall_seconds']
                and physical <= a.PRICING_PREP['output_bytes']
                and allocation(base)['allocated_bytes'] <= sum(
                    a.plan()['actions'][key]['output_bytes'] for key in ('closeout', *NEXT))):
            status, message = 'STOP_RETAINED', 'POSTED_RESOURCE_UPPER_EXCEEDED'
        result = dict(status=status, message=message, error_type=error_type,
                      charged_upper=upper, host_cgroup_cpu_microseconds=used_cpu,
                      host_syscall_rchar_delta=used_read, elapsed_seconds=time.monotonic()-start,
                      all_retained_prep_allocated_bytes=physical,
                      accounting_basis='FULL_POSTED_USER_READ_DECODE_UPPER_NO_REFUND',
                      intent_sha256=sha(common.read(base / ('intent.json' if name == 'closeout'
                                             else 'action-' + name + '-intent.json'))))
        if name == 'closeout' and status == 'PASS':
            result.update(status='PASS_HOST_ONLY_CALENDAR_SUCCESSOR', retained_pins=PINS,
                          source_zip_sha256=ZIP, calendar_pins={relative:sha(common.read(root/relative))
                              for relative in ('pre-renewal-qualified-prices.json','pre-renewal-calendar.json')})
        exclusive_json(base / ('result.json' if name == 'closeout' else 'action-' + name + '-result.json'), result)
        if status != 'PASS':
            exclusive_json(base / 'STOP.json', dict(action=name, **result))
        check_pins(root)
        f.require(status == 'PASS', 'F4HOST_SUCCESSOR_STOP_NO_RETRY')


def closeout():
    from tools.okx_overnight.f4_host_profile import enforce
    from tools.okx_overnight import f4commission_control as ctl
    enforce()
    root = selected_root()
    source = committed()
    f.require(not folder(root).exists() and not c.context()['stage'].exists()
              and not any((root/name).exists() for name in
                  ('pre-renewal-qualified-prices.json','pre-renewal-calendar.json')),
              'F4HOST_ONE_UNSTARTED_HOST_ONLY_CLOSEOUT')
    with ctl.original_db() as db:
        a.pending(db, now_ms=ctl.now())
    upper = a.plan()['actions']['closeout']
    f.require(time.time()+upper['wall_seconds'] < a.PREP_END, 'F4HOST_FIXED_CLOSEOUT_END')
    folder(root).mkdir(mode=0o700)
    posted = dict(upper=upper, source=source, owner_approval=APPROVAL,
                  started_ms=int(time.time()*1000), prep_end=a.PREP_END, deadline=a.DEADLINE,
                  provider_requests=0, container_starts=0, failed_intent_replayed=False)
    exclusive_json(folder(root)/'intent.json', posted)
    resource.setrlimit(resource.RLIMIT_CPU, (295,300))
    signal.alarm(900)
    def qualify_and_calendar():
        proof = full_proof(root)
        exclusive_json(folder(root)/'authenticated-actual-proofs.json', proof)
        calendar()
    metered(root, 'closeout', posted, qualify_and_calendar)
    signal.alarm(0)


def action(name):
    from tools.okx_overnight.f4_host_profile import enforce
    from tools.okx_overnight import f4commission_control as ctl
    enforce()
    root = selected_root()
    with ctl.original_db() as db:
        a.pending(db, now_ms=ctl.now())
    posted = post(root, name)
    def invoke():
        args = common.command(name)
        sys.argv = list(args)
        if name == 'renewal_config':
            stream = io.StringIO()
            with contextlib.redirect_stdout(stream):
                runpy.run_module('tools.okx_overnight.'+args[0], run_name='__main__')
            raw = stream.getvalue().encode()
            f.require(len(raw) <= 65536 and json.loads(raw)['source_zip_sha256'] == ZIP,
                      'F4HOST_EXACT_ONE_RENEWAL_CONFIG')
            exclusive_bytes(folder(root)/'renewal-config.json', raw)
            print(raw.decode(), end='')
        else:
            runpy.run_module('tools.okx_overnight.'+args[0], run_name='__main__')
    metered(root, name, posted, invoke)


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    if argv == ['closeout']:
        closeout()
    elif argv == ['renewal-config']:
        action('renewal_config')
    elif argv == ['renewal-and-admit']:
        # No intervening slot wait after the only fresh renewal.
        action('renewal')
        action('whole_fit_prepare')
    else:
        raise ValueError('F4HOST_ONLY_EXACT_APPROVED_ACTIONS')


if __name__ == '__main__':
    main()
