"""Explicit N2 successor context for the retained C/A1 implementation.

Old C constants/receipts remain immutable. Only a verified terminal handoff
can freeze this new context; the old A1 budget start is never renewed.
"""
from tools.okx_overnight import night_n2 as n, packet_c as original

RUN = n.RUN/'c-successor-v2'
BULK = n.RUN/'a1'
V04 = n.RUN/'v04'
DEADLINE = n.DEADLINE
CAPS = original.CAPS
GIB, MIB = n.GIB, n.MIB
MANIFEST = n.MANIFEST
old = original.old
bounded = original.bounded
digest = original.digest
review_capture = original.review_capture
readiness = original.readiness
verify_capture = original.verify_capture


def validate_activation(doc, *, now):
    from tools.okx_overnight.night_n2_observe import ACTIVATION_SHA
    n.require(digest(doc) == ACTIVATION_SHA, 'N2_C_EXACT_OWNER_ACTIVATION_PIN')
    return n.validate_activation(doc, now=now)


def a1_deadline(reg):
    return min(reg['budget_started_epoch']+10800, DEADLINE)


def validate_registration(reg, phase, activation, ready, *, now):
    n.validate_activation(activation, now=now)
    n.require(reg['packet'] == phase['packet'] == 'N2_C_SUCCESSOR'
        and reg['attempt'] == 'a1' and reg['prior_attempts'] == [] and reg['phase'] == 'N02'
        and reg['caps'] == old.CAPS['N02']
        and reg['activation_sha256'] == digest(activation)
        and reg['phase_activation_sha256'] == digest(phase)
        and phase['predecessor_readiness_sha256'] == digest(ready)
        and reg['readiness'] == ready
        and reg['manifest_sha256'] == MANIFEST
        and reg['phase_started_epoch'] == phase['phase_started_epoch']
        and reg['budget_started_epoch'] == phase['budget_started_epoch']
        and reg['deadline_epoch'] == phase['deadline_epoch'] == a1_deadline(reg)
        and activation['activation_epoch'] <= reg['budget_started_epoch'] <= reg['phase_started_epoch']
        and reg['phase_started_epoch'] >= ready['observed']['finished_epoch']
        and reg['phase_started_epoch'] <= now < reg['deadline_epoch']-60
        and 730 <= reg['cpu_seconds_debit'] < 14940
        and reg['read_bytes_debit'] >= 1024*MIB+55106497
        and reg['metadata_output_bytes_debit'] >= 128*MIB,
        'N2_A1_RETAINED_CLOCK_COSTS_AND_NEW_CLOSEOUT')
