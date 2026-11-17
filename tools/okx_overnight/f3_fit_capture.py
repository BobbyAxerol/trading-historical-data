"""Record bounded actual fit inputs BEFORE a possibly refusing evaluator.

Preparation for a separately frozen successor, NOT wired into stopped F3U.
This helper has no file/provider/launch/ledger API. The caller must supply an
exclusive, durable, private persistence callback and authenticate all inputs.
It never changes an evaluator's caps, decision, return value or exception.
"""
import hashlib
import json
import math

from tools.okx_overnight.f3_prefix_cost import GIB, prefix_work

INPUT_FIELDS = frozenset({
    'charged_cpu_seconds', 'charged_read_bytes', 'policy_cpu_seconds',
    'first_day_members', 'payload_cpu_seconds', 'first_day_payload_bytes',
    'two_day_payload_bytes', 'day_index_bytes', 'late_selection_cpu_seconds',
})
LIMIT_FIELDS = frozenset({
    'worker_cpu_seconds', 'worker_read_bytes',
    'finalization_cpu_seconds', 'finalization_read_bytes',
})


def _require(condition, reason):
    if not condition:
        raise ValueError(reason)


def _encoded(document):
    raw = (json.dumps(document, sort_keys=True, separators=(',', ':'),
                      allow_nan=False) + '\n').encode()
    _require(len(raw) <= 8192, 'F3_FIT_EVIDENCE_MAX8K')
    return raw


def recorded_remaining_fit(evaluate, persist, *, registration_sha256,
                           actual_inputs, limits):
    """Persist exact inputs first; a refusal still propagates unchanged.

    A durable input receipt permits offline reconstruction of CPU/read costs
    even when the existing evaluator raises before returning its estimate.
    No cost, source proof or consumer acceptance is inferred by this helper.
    """
    _require(callable(evaluate) and callable(persist), 'F3_FIT_CALLBACKS_REQUIRED')
    _require(type(registration_sha256) is str and len(registration_sha256) == 64
             and set(registration_sha256) <= set('0123456789abcdef'),
             'F3_FIT_REGISTRATION_BINDING_REQUIRED')
    _require(type(actual_inputs) is dict and set(actual_inputs) == INPUT_FIELDS
             and type(limits) is dict and set(limits) == LIMIT_FIELDS,
             'F3_FIT_EXACT_FIELDS_NO_ARBITRARY_CONTEXT')
    for name in ('charged_cpu_seconds', 'policy_cpu_seconds',
                 'payload_cpu_seconds', 'late_selection_cpu_seconds'):
        value = actual_inputs[name]
        _require(type(value) in (int, float) and math.isfinite(value)
                 and (value >= 0 if name == 'charged_cpu_seconds' else value > 0),
                 'F3_FIT_FINITE_ACTUAL_CPU_REQUIRED')
    _require(type(actual_inputs['charged_read_bytes']) is int
             and actual_inputs['charged_read_bytes'] >= 34 * GIB
             and type(actual_inputs['first_day_members']) is int
             and 1 <= actual_inputs['first_day_members'] <= 8192,
             'F3_FIT_ACTUAL_READ_AND_POPULATION_REQUIRED')
    first, two = (actual_inputs[name] for name in
                  ('first_day_payload_bytes', 'two_day_payload_bytes'))
    _require(type(first) is type(two) is int and 0 < first < two <= 16 * GIB,
             'F3_FIT_ORIGINAL_PAYLOAD_SIZES_REQUIRED')
    prefix_work(actual_inputs['day_index_bytes'])
    _require(all(type(value) is int and value > 0 for value in limits.values()),
             'F3_FIT_EXPLICIT_POSITIVE_LIMITS_REQUIRED')
    raw = _encoded(dict(schema='HMD_OKX_F3_PRE_GATE_INPUTS_V1',
        status='RECORDED_INPUTS_NOT_QUALIFICATION_OR_AUTHORITY',
        registration_sha256=registration_sha256, actual_inputs=actual_inputs,
        limits=limits, consumer_released=False))
    # No evaluation if this durable write fails. Use a detached copy so an
    # evaluator cannot mutate the already recorded input/limits witnesses.
    persist('fit-inputs.json', raw)
    try:
        return evaluate(**json.loads(raw)['actual_inputs'])
    except BaseException as error:
        failure = _encoded(dict(schema='HMD_OKX_F3_PRE_GATE_REFUSAL_V1',
            status='STOP_NOT_RETRY_AUTHORITY', registration_sha256=registration_sha256,
            inputs_sha256=hashlib.sha256(raw).hexdigest(),
            error_type=type(error).__name__[:128], reason=str(error)[:1000],
            consumer_released=False))
        try:
            persist('fit-refusal.json', failure)
        except BaseException:
            # The pre-gate inputs are already durable; never mask the
            # original failure with optional diagnostics (also Python3.10).
            pass
        raise
