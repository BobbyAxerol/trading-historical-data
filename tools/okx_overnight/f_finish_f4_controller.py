"""Original F4 cycle lifecycle; no new admission, capture grant or updater.

The caller must already hold the normal slot, original finite WORKER and
shared-day WORK leases, frozen source/plan and whole-pipeline admission. This
adapter joins the existing actual supervisor and publisher instead of using a
fixture PASS as a terminal or a supplied callback as publication evidence.
All irreversible steps have exclusive intents. An interrupted or failed run
is retained; calling this adapter again cannot replay a GET, CAS or unit.
"""
import hashlib
import time
from pathlib import Path

from collectors.okx.catalog import strict_json
from collectors.okx.venue_bars import require
from tools.okx_overnight.authority import exclusive_json
from tools.okx_overnight import f_finish_f4_profile as profile
from tools.okx_overnight import f_finish_f4_publish as publication
from tools.okx_overnight import f_finish_f4_supervisor as supervisor
from tools.okx_overnight import f_finish_f4_worker as worker
from tools.okx_overnight import f_finish_f4_whole_fit as fit
from tools.okx_overnight import f_finish_f4_schedule as schedule
from tools.okx_overnight.n02_tests import normal_slot

MIB = 1024**2


def predecessors(canary, scheduled, *, now_ms):
    """Content ordering only; execute() still collects original physical facts.

    A new source/lease, immediate second invocation, or follow-latest manifest
    is not a scheduled successor of an accepted original canary.
    """
    require(type(canary) is type(scheduled) is dict and type(now_ms) is int,
        'F4_CONTROLLER_EXACT_PREDECESSOR_DOCUMENTS')
    require(canary.get('status') == 'F4_ACTUAL_SIX_FAMILY_CYCLE_PUBLICATION_AND_THREE_ENV_PASS'
        and canary.get('mode') == 'canary' and canary.get('consumer_released') is True
        and canary.get('original_native_source_cycle_authenticated') is True
        and canary.get('actual_three_environments_pre_and_post_passed') is True,
        'F4_CONTROLLER_ACTUAL_CANARY_PUBLICATION_BEFORE_SCHEDULED')
    require(scheduled.get('mode') == 'scheduled'
        and scheduled.get('manifest_sha256') == canary.get('manifest_sha256')
        and scheduled.get('source_zip_sha256') == canary.get('source_zip_sha256')
        and scheduled.get('cycle_sha256') != canary.get('cycle')
        and type(scheduled.get('scheduled_not_before_ms')) is int
        and type(scheduled.get('canary_completed_ms')) is int
        and scheduled['canary_completed_ms'] < scheduled['scheduled_not_before_ms'] <= now_ms,
        'F4_CONTROLLER_OWN_ACCEPTED_PREDECESSOR_AND_REAL_SCHEDULED_CLOCK')
    return None


def _read(path, pin=None, maximum=4*MIB):
    raw = worker.bounded(path, maximum)
    if pin is not None:
        require(hashlib.sha256(raw).hexdigest() == pin, 'F4_CONTROLLER_FROZEN_RECEIPT_DRIFT')
    return strict_json(raw)


def execute(folder, *, source, command, registration_pin, db, shared,
            activation, token, guard, charge, admit, whole_fit):
    """ONE already-admitted cycle through actual terminal -> users -> CAS.

    admit() must independently authenticate whole-fit/current inputs/profile
    and all original leases. It must raise on failure and return None, never a
    supplied green document. This function grants no admission itself. Native
    and actual three-environment gates are collected by original components.
    A successful return leaves BOTH original leases pending for the scheduled
    cycle and final dual settlement, not a new successful WORKER reservation.
    """
    normal_slot()
    require(all(callable(f) for f in (guard, charge, admit)),
        'F4_CONTROLLER_ORIGINAL_HOST_GUARDS_AND_METER')
    guard()
    fit.require_fit(whole_fit)
    folder, source = Path(folder), Path(source)
    root = Path(profile.CONTROL)
    require(folder.resolve() == folder and folder.is_dir() and not folder.is_symlink()
        and folder.is_relative_to(root), 'F4_CONTROLLER_ORIGINAL_PHYSICAL_SUBSTAGE')
    relative = folder.relative_to(root).as_posix()
    charge('read_bytes', 65536)
    reg = _read(folder/'registration.json', registration_pin, 65536)
    worker.registration(reg, relative=relative, now=time.time())
    charge('read_bytes', 4*MIB)
    require(reg['mode'] in {'canary', 'scheduled'}
        and reg['activation_binding'] == activation and reg['finite_token'] == token
        and reg['source_zip_sha256'] == hashlib.sha256(worker.bounded(source, 4*MIB)).hexdigest(),
        'F4_CONTROLLER_SAME_ORIGINAL_FINITE_WORKER_SOURCE_AND_BINDING')
    require(whole_fit['pins']['source_sha256'] == reg['source_zip_sha256']
        and whole_fit['pins']['manifest_sha256'] == reg['manifest_sha256'],
        'F4_CONTROLLER_WHOLE_FIT_FROZEN_SOURCE_AND_INPUT_MANIFEST')
    supervisor.lease(db, activation=activation, token=token,
        source_pin=reg['source_zip_sha256'], now_ms=int(time.time()*1000))
    worker.work_lease(shared, reg, now_ms=int(time.time()*1000))
    if reg['mode'] == 'scheduled':
        first = folder.parent/'canary'
        receipt = first.parent/'host-canary/cycle-publication.json'
        for key in ('canary_publication_sha256', 'canary_host_result_sha256'):
            fit.digest(reg.get(key))
        charge('read_bytes', 2*MIB+65536)
        canary = _read(receipt, reg['canary_publication_sha256'], MIB)
        completed = _read(first/'host-cycle-result.json', reg['canary_host_result_sha256'], MIB)
        require(completed.get('status') == 'F4_ORIGINAL_CYCLE_USERS_AND_PUBLICATION_COMPLETE_NOT_COMMISSIONED'
            and completed.get('mode') == 'canary'
            and completed.get('publication_sha256') == reg['canary_publication_sha256']
            and completed.get('completed_ms') == reg.get('canary_completed_ms'),
            'F4_CONTROLLER_HASHED_ACTUAL_CANARY_COMPLETION_CLOCK')
        initial = _read(first/'registration.json', maximum=65536)
        require(initial['finite_token'] == token and initial['activation_binding'] == activation
            and initial['scope_sha256'] == reg['scope_sha256']
            and initial['source_zip_sha256'] == reg['source_zip_sha256'],
            'F4_CONTROLLER_NO_SUCCESSFUL_WORKER_OR_SCOPE_RE_RESERVATION')
        predecessors(canary, reg, now_ms=int(time.time()*1000))
        # Independently collect this process's systemd timer/service/journal
        # invocation. A supplied reference or an elapsed clock is NOT a gate.
        require(schedule.authenticate(reg) is None,
            'F4_CONTROLLER_ACTUAL_SCHEDULED_TRIGGER_REQUIRED')
    require(admit() is None, 'F4_CONTROLLER_ADMISSION_RAISES_NOT_GREEN_ATTESTATION')
    intent = folder/'host-cycle-intent.json'
    require(not intent.exists(), 'F4_CONTROLLER_ONE_CYCLE_NO_AUTOMATIC_RETRY')
    charge('output_bytes', 16384)
    exclusive_json(intent, dict(registration_sha256=registration_pin, finite_token=token,
        source_zip_sha256=reg['source_zip_sha256'], epoch=time.time(),
        publication_intended=True, commissioned=False))
    try:
        terminal = supervisor.run_one(folder=folder, mode=reg['mode'],
            name=reg['container_name'], source=source, command=command, reg=reg,
            registration_pin=registration_pin, db=db, activation=activation,
            token=token, admit=admit, guard=guard)
        require(terminal['status'] == 'F4_SUBSTAGE_ACTUAL_CLEAN_TERMINAL_NOT_COMMISSIONING',
            'F4_CONTROLLER_ORIGINAL_ACTUAL_WORKER_TERMINAL')
        receipt = publication.publish(folder, source=source, command=command,
            registration_pin=registration_pin, db=db, shared=shared, guard=guard, charge=charge)
        require(receipt['status'] == 'F4_ACTUAL_SIX_FAMILY_CYCLE_PUBLICATION_AND_THREE_ENV_PASS'
            and receipt['container_id'] == terminal['container_id']
            and receipt['mode'] == reg['mode'] and receipt['cycle'] == reg['cycle_sha256'],
            'F4_CONTROLLER_ORIGINAL_PUBLICATION_NOT_CALLER_SUPPLIED_GREEN')
        guard()
        # Do not settle either lease, install a timer or certify operations:
        # scheduled cycle, heartbeat/alert and whole-phase finalization remain.
        result = dict(status='F4_ORIGINAL_CYCLE_USERS_AND_PUBLICATION_COMPLETE_NOT_COMMISSIONED',
            mode=reg['mode'], registration_sha256=registration_pin,
            container_id=terminal['container_id'], manifest_sha256=receipt['manifest_sha256'],
            publication_sha256=hashlib.sha256(worker.bounded(
                folder.parent/('host-'+reg['mode'])/'cycle-publication.json', MIB)).hexdigest(),
            same_finite_worker_pending=True, shared_work_pending=True,
            completed_ms=int(time.time()*1000),
            updater_commissioned=False, permanent_updater=False)
        exclusive_json(folder/'host-cycle-result.json', result)
        return result
    except BaseException as exc:
        exclusive_json(folder/'host-cycle-failure.json', dict(
            status='F4_ORIGINAL_CYCLE_FAILED_RETAINED_NO_RETRY',
            error_type=type(exc).__name__, reason=str(exc)[:240],
            registration_sha256=registration_pin, finite_token=token,
            reservations_retained=True, automatic_rollback=False, commissioned=False))
        raise
