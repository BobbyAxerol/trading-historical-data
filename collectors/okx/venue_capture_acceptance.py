"""Full stopped-capture source reconciliation, not publication or scan authority.

The admitted caller owns real terminal/profile/accounting, exact input pins,
DB hashing, process CPU/rchar/RSS and output caps. Reuse the immutable original
inventory and page/current/grid auditors. Never instantiate a source writer.
"""
from dataclasses import asdict
import hashlib

from .venue_bars import require
from .venue_journal import Request, encoded
from .venue_native_rest import MinuteRequest
from .venue_page_acceptance import read_and_audit_page, request_binding
from .venue_readonly_inventory import audit_committed_windows, open_inventory


def planned_requests(plan):
    """Exact bounded frozen-plan membership, not a current-registry expansion."""
    require(isinstance(plan, dict) and isinstance(plan.get('minute'), dict)
        and isinstance(plan.get('metrics'), dict), 'V06_CAPTURE_FROZEN_PLAN_SHAPE')
    result = {}
    for kind, documents in (('minute', plan['minute'].get('tasks')),
                            ('metrics', plan['metrics'].get('tasks'))):
        require(isinstance(documents, list) and len(documents) <= 16039,
            'V06_CAPTURE_BOUNDED_PLAN_TASKS')
        for item in documents:
            require(isinstance(item, dict), 'V06_CAPTURE_EXACT_PLANNED_TASK')
            document = item.get('request') if kind == 'minute' else item
            require(isinstance(document, dict), 'V06_CAPTURE_EXACT_PLANNED_REQUEST')
            request = (MinuteRequest if kind == 'minute' else Request)(**document)
            binding, _ = request_binding(request)
            require((request.kind == 'minute') == (kind == 'minute'),
                'V06_CAPTURE_NATIVE_JOURNAL_KIND')
            require(binding not in result and len(result) < 16039,
                'V06_CAPTURE_DUPLICATE_OR_TOO_MANY_PLANNED_BINDINGS')
            if kind == 'minute':
                require(item.get('symbol') == request.instrument['inst_id']
                    and item.get('start_ms') == request.start_ms
                    and item.get('end_ms') == request.end_ms,
                    'V06_CAPTURE_PLAN_TASK_REQUEST_DISAGREEMENT')
            result[binding] = (kind, request)
    return result


def retained_windows(capture, requests):
    """Match every initialized window, without promoting missing tasks to EOF."""
    require(isinstance(capture, dict) and isinstance(capture.get('journal_summaries'), dict)
        and set(capture['journal_summaries']) == {'minute', 'metrics'},
        'V06_CAPTURE_RETAINED_SUMMARIES')
    result = {}
    for kind, summaries in capture['journal_summaries'].items():
        require(isinstance(summaries, list) and len(summaries) <= 16039,
            'V06_CAPTURE_BOUNDED_SUMMARIES')
        for summary in summaries:
            binding = summary.get('binding')
            require(binding in requests and requests[binding][0] == kind
                and binding not in result, 'V06_CAPTURE_FOREIGN_OR_DUPLICATE_SUMMARY')
            request = requests[binding][1]
            require(summary.get('series') == encoded([request.kind,
                request.instrument['inst_id']]).decode()
                and type(summary.get('pages')) is int and 0 <= summary['pages'] <= 150000
                and all(summary.get(key) is None or type(summary[key]) is int
                    and 0 <= summary[key] for key in ('rows', 'revisions', 'unchanged')),
                'V06_CAPTURE_EXACT_SUMMARY_IDENTITY_COUNTS')
            result[binding] = summary
    return result


def window_membership(state, request, kind, requests, summaries):
    """Refuse a foreign request BEFORE accessing any of its raw/Parquet pages."""
    binding, _ = request_binding(request)
    require(binding in requests and binding in summaries
        and requests[binding][0] == kind
        and type(request) is type(requests[binding][1])
        and asdict(request) == asdict(requests[binding][1]),
        'V06_CAPTURE_WINDOW_OUTSIDE_EXACT_FROZEN_PLAN')
    summary = summaries[binding]
    require(state['binding'] == binding and state['series'] == summary['series']
        and state['pages'] == summary['pages'] and state['cursor'] == summary['cursor']
        and state['status'] == summary['status'], 'V06_CAPTURE_TERMINAL_SUMMARY_DRIFT')


def reconcile_original_capture(roots, pins, plan, capture, *, guard, terminal_guard,
                               charge, witness, report, progress=lambda value: None,
                               page_auditor=read_and_audit_page):
    """Actually inspect BOTH original journals with constant page memory.

    No source DB is opened before the real caller's guard. A metadata pass over
    at most 16,039 windows checks frozen-plan membership before payload access.
    Then exactly one existing raw/Parquet/current/grid audit runs per page.
    ``witness`` streams physical hashes/identities to bounded private evidence;
    ``report`` streams per-window results, not a history-sized Python row list.
    Fixture callbacks are not production terminal/profile/resource evidence.
    """
    require(isinstance(roots, dict) and set(roots) == {'minute', 'metrics'}
        and isinstance(pins, dict) and set(pins) == set(roots)
        and all(callable(fn) for fn in (guard, terminal_guard, charge, witness,
                                       report, progress, page_auditor)),
        'V06_CAPTURE_EXPLICIT_ADMITTED_PIPELINE')
    terminal_guard(); guard()
    requests = planned_requests(plan)
    require(capture.get('status') == 'CAPTURE_WINDOWS_STOPPED_REQUIRES_ACCEPTANCE'
        and type(capture.get('tasks_total')) is int
        and capture['tasks_total'] == len(requests)
        and capture.get('consumer_released') is False
        and capture.get('source_history_complete') is False,
        'V06_CAPTURE_UNACCEPTED_TERMINAL_PLAN_BINDING')
    summaries = retained_windows(capture, requests)
    seen, totals, page_count = set(), {}, 0
    witness_digest = hashlib.sha256()
    for kind in ('minute', 'metrics'):
        initialized = {binding for binding in summaries if requests[binding][0] == kind}
        with open_inventory(roots[kind], pins[kind], kind=kind, guard=guard,
                terminal_guard=terminal_guard, charge=charge) as inventory:
            found = set()
            for state, request in inventory.windows():
                window_membership(state, request, kind, requests, summaries)
                require(state['binding'] not in found, 'V06_CAPTURE_DUPLICATE_SOURCE_WINDOW')
                found.add(state['binding'])
            require(found == initialized, 'V06_CAPTURE_MISSING_OR_EXTRA_INITIALIZED_WINDOW')

            def audit(page, request):
                nonlocal page_count
                result = page_auditor(roots[kind], page, request, guard=guard,
                    charge=charge, terminal_guard=terminal_guard)
                physical = dict(kind=kind, binding=result['binding'],
                    ordinal=result['ordinal'], physical_files=result.get('physical_files', []))
                witness_digest.update(encoded(physical) + b'\n')
                witness(physical)
                page_count += 1
                if page_count % 128 == 0:
                    progress(dict(pages_audited=page_count, kind=kind,
                        current_binding=result['binding'], current_ordinal=result['ordinal']))
                return result

            def checked_report(value):
                binding = value['binding']; expected = summaries[binding]
                require(binding not in seen
                    and value['pages_audited'] == expected['pages']
                    and value['written_rows'] == (expected['rows'] or 0)
                    and value['revision_rows'] == (expected['revisions'] or 0)
                    and value['unchanged_rows'] == (expected['unchanged'] or 0)
                    and value['final_cursor'] == expected['cursor']
                    and value['source_disposition'] == expected['status'],
                    'V06_CAPTURE_ACTUAL_RESULT_TERMINAL_COUNTS_DRIFT')
                seen.add(binding)
                report(dict(kind=kind, **value))

            totals[kind] = audit_committed_windows(inventory, audit=audit,
                consume=lambda state, request, rows: None, report=checked_report,
                reconcile_current=True, reconcile_coverage=True)
    require(seen == set(summaries), 'V06_CAPTURE_UNAUDITED_INITIALIZED_WINDOWS')
    terminal_guard(); guard()
    missing = sorted(set(requests) - seen)
    unqualified = sorted({request.instrument['inst_id'] for _, request in requests.values()
        if request.instrument['inst_type'] == 'FUTURES'
        and request.instrument['listed_ms'] is None})
    return dict(status='V06_ORIGINAL_COMMITTED_SOURCE_CURRENT_GRID_AUDITED_NOT_RELEASE',
        planned_tasks=len(requests), initialized_windows=len(seen),
        uninitialized_tasks=len(missing), uninitialized_bindings=missing,
        uninitialized_means_eof=False, journals=totals,
        pages_audited=page_count, physical_witness_digest_sha256=witness_digest.hexdigest(),
        unqualified_delivery_lifecycle_ids=unqualified,
        unresolved_pending_rows=sum(value['unresolved_pending_rows'] for value in totals.values()),
        source_history_complete=False, data_accepted=False, consumer_released=False,
        compaction_performed=False, reader_benchmark_performed=False,
        provider_gets=0, original_runtime_writes=0, raw_deleted=0)
