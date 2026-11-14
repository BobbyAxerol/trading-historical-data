"""Opt-in exact-ID50047 isolation; no launcher or new runtime authority.

Reuse the original transport receipts and journal cursors. The separate small
ledger records unresolved source availability, never accepted bars or EOF.
Original response bodies, receipts, pages, cursors and costs are not rewritten.
"""
from dataclasses import asdict
import hashlib
from pathlib import Path
import re

from .catalog import QualificationError, strict_json
from .numeric_archive import atomic_json
from .venue_acceptance_preparation import classify_settled_id_response
from .venue_bars import Instrument, require
from .venue_journal import encoded
from .venue_native_rest import MinuteRequest

CONTRACT = 'hmd-v06-exact-id-source-unavailable-v1'
CAP = 128 * 1024
ERRORS = {'V06_TRANSPORT_STOP_V06_SOURCE_ERROR_RETRIES_EXHAUSTED'}


def pin(raw):
    return hashlib.sha256(raw).hexdigest()


def document(raw):
    try:
        return strict_json(raw)
    except (ValueError, UnicodeError, TypeError):
        raise QualificationError('V06_RECOVERY_MALFORMED_EVIDENCE_JSON') from None


def settled_failure_witness(*, receipt_raw, body_raw, budget, request,
                            journal_state, plan_sha256, latest=True):
    """Pure exact binding check, also usable for bounded read-only diagnosis."""
    require(isinstance(receipt_raw, bytes) and len(receipt_raw) <= 16384
        and isinstance(body_raw, bytes) and len(body_raw) < 2*1024**2,
        'V06_RECOVERY_BOUNDED_SOURCE_EVIDENCE')
    require(type(request) is MinuteRequest and isinstance(journal_state, dict)
        and isinstance(plan_sha256, str) and re.fullmatch('[a-f0-9]{64}', plan_sha256),
        'V06_RECOVERY_EXACT_REQUEST_AND_PLAN')
    instrument = Instrument(**request.instrument).validate()
    receipt, body = document(receipt_raw), document(body_raw)
    require(isinstance(receipt, dict) and isinstance(body, dict)
        and body.get('code') == '50047' and body.get('data') == [],
        'V06_RECOVERY_ONLY_EXACT_50047_NOT_EMPTY_OR_OTHER_ERROR')
    classified = classify_settled_id_response(http_status=receipt.get('http_status'),
        code=body['code'], instrument=instrument)
    require(isinstance(budget, dict) and budget.get('pending') is None
        and budget.get('delivery') is None and type(budget.get('reserved_bytes')) is int
        and budget['reserved_bytes'] == 0
        and type(budget.get('attempts')) is int and budget['attempts'] > 0
        and type(budget.get('response_bytes')) is int
        and budget['response_bytes'] >= len(body_raw),
        'V06_RECOVERY_ACCOUNTING_MUST_BE_SETTLED')
    attempt = receipt.get('attempt')
    require(type(attempt) is int and 0 < attempt <= budget['attempts'] <= 150000
        and (not latest or attempt == budget['attempts']), 'V06_RECOVERY_ATTEMPT_BINDING')
    binding = pin(encoded(asdict(request)))
    point = dict(journal='minute', binding=binding, page=journal_state.get('pages'))
    require(journal_state.get('binding') == binding
        and document(journal_state.get('request', '')) == asdict(request)
        and type(point['page']) is int and point['page'] >= 0
        and journal_state.get('status') in {'IN_PROGRESS', 'PAGE_COMMITTED_NOT_COMPLETE'}
        and receipt.get('checkpoint') == point
        and receipt.get('path') == request.path
        and receipt.get('params') == request.params(journal_state.get('cursor')),
        'V06_RECOVERY_UNCHANGED_REQUEST_CURSOR_AND_PAGE')
    require(receipt.get('status') == 'SOURCE_ERROR_RETAINED'
        and receipt.get('body_path') == f'responses/{attempt:06d}.body.json'
        and type(receipt.get('bytes')) is int and receipt['bytes'] == len(body_raw)
        and receipt.get('sha256') == pin(body_raw)
        and receipt.get('content_type') == 'application/json'
        and type(receipt.get('observed_ms')) is int and receipt['observed_ms'] > 0,
        'V06_RECOVERY_COMPLETE_EXACT_RESPONSE')
    return dict(contract=CONTRACT, symbol=instrument.inst_id, journal='minute',
        binding=binding, plan_sha256=plan_sha256, checkpoint=point,
        cursor_not_advanced=journal_state.get('cursor'),
        request=asdict(request), path=request.path, params=receipt['params'],
        attempt=attempt, receipt_sha256=pin(receipt_raw),
        body_sha256=pin(body_raw), body_bytes=len(body_raw),
        observed_ms=receipt['observed_ms'], disposition=classified['status'],
        source_code='50047', source_eof=False, empty_response=False,
        replacement_instrument_followed=False, cursor_advanced=False,
        source_history_complete=False, consumer_released=False)


class SettledSourceRecovery:
    """Bounded sidecar policy used ONLY by an explicitly opted-in caller.

    A worker/registration with its own valid new start grant must supply this
    option. Construction and these helpers never issue an HTTP request. Full
    journal/payload integrity and start authorization remain caller-owned.
    """
    def __init__(self, root, plan, transport, guard):
        self.root = Path(root).absolute()
        self.plan_sha = pin(encoded(plan))
        self.authority = plan['authority_sha256']
        self.transport, self.guard = transport, guard
        require(self.root.resolve() == self.root and not self.root.is_symlink()
            and transport.state.get('authority_sha256') == self.authority,
            'V06_RECOVERY_PHYSICAL_ROOT_AND_AUTHORITY')
        self.path = self.root/'source-unavailable-v1.json'
        self.requests = {pin(encoded(task['request'])): MinuteRequest(**task['request'])
            for task in plan['minute']['tasks']}
        self.records = {}

    def _read(self, path, cap):
        self.guard()
        path = Path(path)
        require(path.resolve() == path.absolute() and not path.is_symlink()
            and path.is_file() and path.stat().st_size <= cap,
            'V06_RECOVERY_PHYSICAL_BOUNDED_EVIDENCE_FILE')
        raw = path.read_bytes()
        require(len(raw) <= cap, 'V06_RECOVERY_EVIDENCE_GREW')
        return raw

    def _witness(self, attempt, journals, *, latest):
        require(type(attempt) is int and 0 < attempt <= 150000,
            'V06_RECOVERY_FINITE_ATTEMPT')
        base = self.transport.root/'responses'
        receipt_raw = self._read(base/f'{attempt:06d}.json', 16384)
        receipt = document(receipt_raw)
        point = receipt.get('checkpoint') if isinstance(receipt, dict) else None
        require(isinstance(point, dict) and point.get('journal') == 'minute'
            and point.get('binding') in self.requests,
            'V06_RECOVERY_ERROR_WITHIN_ORIGINAL_PLAN')
        request = self.requests[point['binding']]
        body_raw = self._read(base/f'{attempt:06d}.body.json', 2*1024**2-1)
        journal = journals['minute']
        require(not journal.pending_path(point['binding']).exists(),
            'V06_RECOVERY_NO_UNRECOVERED_PENDING_PAGE')
        witness = settled_failure_witness(receipt_raw=receipt_raw, body_raw=body_raw,
            budget=self.transport.state, request=request,
            journal_state=journal.state(point['binding']), plan_sha256=self.plan_sha,
            latest=latest)
        return witness

    def restore(self, journals):
        if self.path.exists() or self.path.is_symlink():
            saved = document(self._read(self.path, CAP))
            require(isinstance(saved, dict) and saved.get('contract') == CONTRACT
                and saved.get('authority_sha256') == self.authority
                and saved.get('plan_sha256') == self.plan_sha
                and isinstance(saved.get('records'), dict) and len(saved['records']) <= 32,
                'V06_RECOVERY_IMMUTABLE_LEDGER_BINDING')
            for symbol, witness in saved['records'].items():
                require(isinstance(witness, dict) and witness.get('symbol') == symbol
                    and witness == self._witness(witness.get('attempt'), journals, latest=False),
                    'V06_RECOVERY_RETAINED_WITNESS_CHANGED')
            self.records = saved['records']
        # Recover the terminal retained50047 BEFORE retrying that request. Only
        # the exact known source error can seed a new record, never a failed GET.
        budget = self.transport.state
        require(budget.get('pending') is None and budget.get('delivery') is None
            and budget.get('reserved_bytes') == 0, 'V06_RECOVERY_ACCOUNTING_MUST_BE_SETTLED')
        if budget['attempts']:
            last = document(self._read(self.transport.root/'responses'/
                f'{budget["attempts"]:06d}.json', 16384))
            require(isinstance(last, dict), 'V06_RECOVERY_TERMINAL_RECEIPT_REQUIRED')
            if last.get('status') == 'SOURCE_ERROR_RETAINED':
                self._store(self._witness(budget['attempts'], journals, latest=True))

    def _store(self, witness):
        symbol = witness['symbol']
        if symbol in self.records:
            require(self.records[symbol] == witness, 'V06_RECOVERY_IMMUTABLE_SOURCE_DISPOSITION')
            return
        require(len(self.records) < 32, 'V06_RECOVERY_DATED_ID_CAP')
        records = self.records | {symbol: witness}
        document = dict(contract=CONTRACT, authority_sha256=self.authority,
            plan_sha256=self.plan_sha, records=records)
        require(len(encoded(document)) <= CAP and not self.path.is_symlink()
            and not self.path.with_name(self.path.name+'.tmp').is_symlink(),
            'V06_RECOVERY_LEDGER_BYTE_OR_SYMLINK_CAP')
        self.guard()
        atomic_json(self.path, document)
        self.records = records

    def handle(self, exc, *, kind, request, binding, journals):
        if not isinstance(exc, QualificationError) or str(exc) not in ERRORS or kind != 'minute':
            raise exc
        witness = self._witness(self.transport.state['attempts'], journals, latest=True)
        require(witness['binding'] == binding and witness['request'] == asdict(request),
            'V06_RECOVERY_FAILED_TASK_MATCH')
        self._store(witness)

    def excluded(self, request):
        return request.instrument['inst_id'] in self.records

    def summary(self):
        return dict(source_unavailable_symbols=sorted(self.records),
            source_unavailable_records=len(self.records), source_history_complete=False,
            source_unavailable_ledger=str(self.path.name),
            runtime_retry_authorized=False, consumer_released=False)
