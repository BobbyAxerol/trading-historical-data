"""Finite F reservation ledger; authority/accounting, NOT worker admission.

Only stdlib. Caller must independently prove committed source, actual profile,
mount/health/locks, data/reader gates and one-heavy admission. Generated ledger
tests do not prove those. Never open an original market-data database here.
"""
from contextlib import contextmanager
from functools import lru_cache
import hashlib
import json
import sqlite3

GIB = 1024**3
ACTIVATED = 1794736238
DEADLINE = ACTIVATED + 7*86400
APPROVAL = ('Duyệt toàn bộ gói F và bắt đầu goal; tự chuyển bước, sửa lỗi và '
            'commissioning updater trong đúng phạm vi, quota và điều kiện dừng nêu trên.')
BASELINE = '754bb1421bd7b48b7f0c3a67a688ad4db94cba66fd06659f6296485108cf7284'
CAPS = dict(cpu_millis=180000000, read_bytes=2048*GIB, output_bytes=160*GIB,
            requests=4000, response_bytes=16*GIB)
STAGES = dict(F0=(10000000, 64*GIB, 8*GIB),
              F2=(60000000, 768*GIB, 56*GIB),
              F3=(30000000, 384*GIB, 16*GIB),
              F4=(15000000, 192*GIB, 16*GIB),
              F5=(65000000, 640*GIB, 64*GIB))
TEMP_CAP = 128*GIB
CORRECTIONS = frozenset(('HARNESS', 'IMPORT', 'PATH', 'SAME_MOUNT_RENAME',
                         'BATCHING', 'STREAMING', 'SQLITE', 'CONTROLLER', 'REPORT'))
HARD_FAILURES = frozenset(('OOM', 'EXIT_137', 'FORCED_KILL', 'REBOOT', 'MOUNT',
                           'HASH', 'ACCOUNTING', 'DISK_FLOOR', 'MEMORY_FLOOR'))


class Refused(RuntimeError):
    pass


def require(value, reason):
    if not value:
        raise Refused(reason)


def encoded(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'),
                      ensure_ascii=False, allow_nan=False).encode()


def digest(value):
    require(type(value) is str and len(value) == 64
            and all(c in '0123456789abcdef' for c in value), 'F_EXACT_SHA256')
    return value


def costs(**values):
    require(not set(values)-set(CAPS), 'F_KNOWN_EXACT_COST_FIELDS')
    out = {key: values.get(key, 0) for key in CAPS}
    require(all(type(n) is int and 0 <= n <= 2**63-1 for n in out.values()),
            'F_NONNEGATIVE_INTEGER_COSTS')
    return out


def _policy_snapshot():
    return (ACTIVATED,DEADLINE,tuple(CAPS.items()),
        tuple((k,tuple(v)) for k,v in STAGES.items()),TEMP_CAP,
        tuple(sorted(CORRECTIONS)),tuple(sorted(HARD_FAILURES)))


def _policy_document(snapshot):
    activated,deadline,caps,stages,temp,corrections,failures=snapshot
    value=dict(schema='HMD_OKX_FINISH_F_BUDGET_V1',activated=activated,
        deadline=deadline,caps=dict(caps),stages=dict(stages),temp_peak_bytes=temp,
        max_new_worker_starts=3,a1_new_full_starts=0,corrections=list(corrections),
        hard_failures=list(failures),get_interval_millis=1000,
        pending_blocks_new_reservation=True,raw_delete=False,worker_or_publication_authority=False)
    return value


def policy():
    # Retained original canonical definition, also the uncached oracle.
    return dict(schema='HMD_OKX_FINISH_F_BUDGET_V1',activated=ACTIVATED,
        deadline=DEADLINE,caps=CAPS,stages=STAGES,temp_peak_bytes=TEMP_CAP,
        max_new_worker_starts=3,a1_new_full_starts=0,
        corrections=sorted(CORRECTIONS),hard_failures=sorted(HARD_FAILURES),
        get_interval_millis=1000,pending_blocks_new_reservation=True,
        raw_delete=False,worker_or_publication_authority=False)


def policy_sha_original():return hashlib.sha256(encoded(policy())).hexdigest()


@lru_cache(maxsize=16)
def _policy_digest(snapshot):
    raw=encoded(_policy_document(snapshot))
    require(raw==encoded(policy()),'F_POLICY_PURE_SNAPSHOT_EXACT_CANONICAL_BYTES')
    return hashlib.sha256(raw).hexdigest()


def policy_sha():
    # Every mutable policy input is sampled each time; cache only the pure
    # serialization/hash. No DB/authority/lease/state or clock is cached.
    return _policy_digest(_policy_snapshot())


@contextmanager
def transaction(db):
    db.execute('BEGIN IMMEDIATE')
    try:
        yield
        db.execute('COMMIT')
    except BaseException:
        if db.in_transaction:
            db.execute('ROLLBACK')
        raise


def create(db, *, binding, now_ms):
    """Caller supplies a NEW explicit private DB; never reset an existing one."""
    digest(binding)
    require(type(now_ms) is int and ACTIVATED*1000 <= now_ms < DEADLINE*1000,
            'F_FIXED_CLOCK_AT_CREATION')
    require(not db.in_transaction and not db.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table'").fetchone(), 'F_NEW_DB_ONLY')
    with transaction(db):
        db.execute('CREATE TABLE meta(id INTEGER PRIMARY KEY CHECK(id=1),'
            'binding TEXT NOT NULL,policy TEXT NOT NULL,last_ms INTEGER NOT NULL,'
            'last_get_ms INTEGER,temp_peak INTEGER NOT NULL,stop_reason TEXT)')
        db.execute('CREATE TABLE reservations(token TEXT PRIMARY KEY,stage TEXT NOT NULL,'
            'kind TEXT NOT NULL,source_sha TEXT NOT NULL,reserved TEXT NOT NULL,'
            'actual TEXT,state TEXT NOT NULL,fault TEXT,started_ms INTEGER NOT NULL,'
            'ended_ms INTEGER,gets INTEGER NOT NULL,response INTEGER NOT NULL)')
        db.execute('INSERT INTO meta VALUES(1,?,?,?,?,?,NULL)',
            (binding, policy_sha(), now_ms, None, 0))


def effective_deadline(db):
    from tools.okx_overnight import f4r_context as context
    import os
    if os.environ.get(context.KEY) in context.COMMISSION_CONTEXTS:
        from tools.okx_overnight import f4commission_authority as commission
        present=False
        if os.environ.get(context.KEY) in context.SUCCESSOR_CONTEXTS:
            candidate=context.authority_module(os.environ[context.KEY])
            if candidate.exists(db):commission=candidate;present=True
            elif os.environ.get(context.KEY) in context.CPU_CONTEXTS and candidate.parent.exists(db):
                candidate.parent.authority(db)
                commission=candidate.parent
            elif os.environ.get(context.KEY)==context.MIRROR_NAME and candidate.parent.exists(db):
                candidate.parent.authority(db)
                commission=candidate.parent
            elif os.environ.get(context.KEY)==context.FASTPATH_NAME and candidate.parent.exists(db):
                candidate.predecessor(db)
                commission=candidate.parent
            elif os.environ.get(context.KEY)==context.DATED_RECOVERY_NAME and candidate.parent.exists(db):
                # BEFORE correction registration, authenticate the exact
                # existing dated ancestor, not an expired generic fallback.
                # A present correction must validate itself: never fall back
                # after its validation fails or infer a clock from context.
                _,pin=candidate.parent.authority(db)
                require(pin==candidate.OLD_AUTHORITY,'F_DATED_RECOVERY_EXACT_BOOTSTRAP_ANCESTOR')
                commission=candidate.parent
        # Re-read presence on every invocation, not twice on the same happy
        # path. authenticated_deadline still reads every pinned live row and
        # fails shut if the selected table disappears after this SELECT.
        if present or commission.exists(db):
            return commission.authenticated_deadline(db)
    return DEADLINE


def _meta(db, binding, now_ms, *, active=True):
    digest(binding)
    row = db.execute('SELECT binding,policy,last_ms,last_get_ms,temp_peak,stop_reason '
                     'FROM meta WHERE id=1').fetchone()
    require(row is not None and row[0] == binding and row[1] == policy_sha(),
            'F_IMMUTABLE_BINDING_AND_POLICY')
    require(type(now_ms) is int and row[2] <= now_ms, 'F_NO_BACKDATED_CLOCK')
    if active:
        require(ACTIVATED*1000 <= now_ms < effective_deadline(db)*1000, 'F_FIXED_DEADLINE')
        require(row[5] is None, 'F_STOPPED_RETAINED_LEDGER')
    return row


def _totals(db, stage=None):
    totals = costs()
    query = 'SELECT reserved,actual,gets,response FROM reservations'
    args = ()
    if stage is not None:
        query += ' WHERE stage=?'; args = (stage,)
    for reserved, actual, gets, response in db.execute(query, args):
        item = costs(**json.loads(actual or reserved))
        # Observed traffic overruns cannot disappear behind an unsettled lease.
        item['requests'] = max(item['requests'], gets)
        item['response_bytes'] = max(item['response_bytes'], response)
        for key in totals:
            totals[key] += item[key]
    if stage in (None, 'F4'):
        from tools.okx_overnight import f4reentry
        totals['cpu_millis'] += f4reentry.preparation_addon(db)
    return totals


def effective_stages(db):
    """Authenticate an additive owner amendment; original policy stays intact.

    No legacy row, policy digest, start counter, clock or cost is rewritten.
    Merely creating a similarly named table cannot grant a larger envelope.
    """
    from tools.okx_overnight import f_finish_f4_amendment as amendment
    from tools.okx_overnight import f4r_authority
    from tools.okx_overnight import f4complete_authority
    from tools.okx_overnight import f4complete_m4_authority
    from tools.okx_overnight import f4complete_m5_authority
    from tools.okx_overnight import f4now_authority
    from tools.okx_overnight import f4journal_authority
    from tools.okx_overnight import f4full_authority
    from tools.okx_overnight import f4gap_authority
    from tools.okx_overnight import f4verified_authority
    previous=f4gap_authority.effective_stages(db,f4full_authority.effective_stages(db,f4journal_authority.effective_stages(db,f4now_authority.effective_stages(db,f4complete_m5_authority.effective_stages(db,f4complete_m4_authority.effective_stages(db,
        f4complete_authority.effective_stages(db,f4r_authority.effective_stages(db,amendment.effective_stages(db)))))))))

    from tools.okx_overnight import f4verified_v2_authority
    from tools.okx_overnight import f4guard_cost_authority
    from tools.okx_overnight import f4union_authority
    from tools.okx_overnight import f4commission_authority
    result=f4commission_authority.effective_stages(db,f4union_authority.effective_stages(db,f4guard_cost_authority.effective_stages(db,
        f4verified_v2_authority.effective_stages(db,f4verified_authority.effective_stages(db,previous)))))
    from tools.okx_overnight import f4r_context as context
    import os
    if os.environ.get(context.KEY) in context.SUCCESSOR_CONTEXTS:
        result=context.authority_module(os.environ[context.KEY]).effective_stages(db,result)
    return result


def effective_caps(db):
    from tools.okx_overnight import f4journal_authority
    from tools.okx_overnight import f4full_authority
    from tools.okx_overnight import f4receipt_authority
    from tools.okx_overnight import f4pin_authority
    from tools.okx_overnight import f4gap_authority
    from tools.okx_overnight import f4verified_authority
    previous=f4gap_authority.effective_caps(db,f4pin_authority.effective_caps(db,f4receipt_authority.effective_caps(db,
        f4full_authority.effective_caps(db,f4journal_authority.effective_caps(db,CAPS)))))

    from tools.okx_overnight import f4verified_v2_authority
    from tools.okx_overnight import f4guard_cost_authority
    from tools.okx_overnight import f4union_authority
    from tools.okx_overnight import f4commission_authority
    result=f4commission_authority.effective_caps(db,f4union_authority.effective_caps(db,f4guard_cost_authority.effective_caps(db,
        f4verified_v2_authority.effective_caps(db,f4verified_authority.effective_caps(db,previous)))))
    from tools.okx_overnight import f4r_context as context
    import os
    if os.environ.get(context.KEY) in context.SUCCESSOR_CONTEXTS:
        result=context.authority_module(os.environ[context.KEY]).effective_caps(db,result)
    return result


def _limits(totals, stage=None, *, db=None):
    caps = (CAPS if db is None else effective_caps(db)) if stage is None else dict(zip(
        ('cpu_millis', 'read_bytes', 'output_bytes'),
        (STAGES if db is None else effective_stages(db))[stage]))
    return all(totals[key] <= value for key, value in caps.items())


def reserve(db, *, binding, token, stage, kind, source_sha, budget, now_ms,
            temp_peak_bytes=0):
    """Reserve BEFORE IO/start. One unresolved lease blocks every successor."""
    digest(token); digest(source_sha); budget = costs(**budget)
    from tools.okx_overnight import f4cpu
    require(stage in STAGES and (kind in {'PREP', 'WORKER', 'PROBE'} or
        kind=='CPU_SUPPLEMENT' and f4cpu.selected()), 'F_KNOWN_NEW_STAGE_KIND')
    require(not (stage == 'F0' and kind == 'WORKER'), 'F_CONTROL_NEVER_FULL_A1')
    require(type(temp_peak_bytes) is int and 0 <= temp_peak_bytes <= TEMP_CAP,
            'F_TEMP_RESERVATION_CAP')
    with transaction(db):
        _meta(db, binding, now_ms)
        if kind=='CPU_SUPPLEMENT':
            require(f4cpu.permits_extra_hold(db,token=token,stage=stage,kind=kind,budget=budget,
                source_sha=source_sha,now_ms=now_ms),'F_CPU_SUPPLEMENT_ONLY_AUTHENTICATED_LINK')
        if db.execute("SELECT 1 FROM reservations WHERE state='PENDING'").fetchone():
            from tools.okx_overnight import f4complete_m3_authority as m3
            from tools.okx_overnight import f4gap_authority as gap
            from tools.okx_overnight import f4producer_contract as producer
            from tools.okx_overnight import f4rewindow as rewindow
            from tools.okx_overnight import f4calendar_window as window
            from tools.okx_overnight import f4single_successor as single
            from tools.okx_overnight import f4utc_authority as utc
            from tools.okx_overnight import f4cache_authority as cache
            from tools.okx_overnight import f4dated_authority as dated
            from tools.okx_overnight import f4exact,f4disk,f4metadata
            require(f4metadata.permits_extra_hold(db,token=token,stage=stage,kind=kind,budget=budget,
                source_sha=source_sha,now_ms=now_ms) or f4disk.permits_extra_hold(db,token=token,stage=stage,kind=kind,budget=budget,
                source_sha=source_sha,now_ms=now_ms) or f4exact.permits_extra_hold(db,token=token,stage=stage,kind=kind,budget=budget,
                source_sha=source_sha,now_ms=now_ms) or f4cpu.permits_extra_hold(db,token=token,stage=stage,kind=kind,budget=budget,
                source_sha=source_sha,now_ms=now_ms) or dated.permits_extra_hold(db,token=token,stage=stage,kind=kind,budget=budget,
                source_sha=source_sha,now_ms=now_ms) or m3.permits_extra_hold(db,token=token,stage=stage,kind=kind,budget=budget,
                source_sha=source_sha,now_ms=now_ms) or gap.permits_probe_hold(db,
                    token=token,stage=stage,kind=kind,budget=budget,source_sha=source_sha,now_ms=now_ms)
                or producer.permits_extra_hold(db,token=token,stage=stage,kind=kind,budget=budget,
                    source_sha=source_sha,now_ms=now_ms)
                or rewindow.permits_extra_hold(db,token=token,stage=stage,kind=kind,budget=budget,
                    source_sha=source_sha,now_ms=now_ms)
                or window.permits_extra_hold(db,token=token,stage=stage,kind=kind,budget=budget,
                    source_sha=source_sha,now_ms=now_ms)
                or single.permits_extra_hold(db,token=token,stage=stage,kind=kind,budget=budget,
                    source_sha=source_sha,now_ms=now_ms)
                or utc.permits_extra_hold(db,token=token,stage=stage,kind=kind,budget=budget,
                    source_sha=source_sha,now_ms=now_ms)
                or cache.permits_extra_hold(db,token=token,stage=stage,kind=kind,budget=budget,
                    source_sha=source_sha,now_ms=now_ms),
                'F_PENDING_RESERVATION_NOT_SETTLED')
        require(not db.execute('SELECT 1 FROM reservations WHERE token=?', (token,)).fetchone(),
                'F_NO_REUSED_RESERVATION_TOKEN')
        if kind == 'WORKER':
            previous = db.execute("SELECT state,fault FROM reservations WHERE stage=? AND kind='WORKER' "
                                  'ORDER BY started_ms, rowid', (stage,)).fetchall()
            from tools.okx_overnight import f4complete_m5_authority as m5
            exact_m5=m5.permits_successor(db,token=token,stage=stage,kind=kind,previous=previous)
            from tools.okx_overnight import f4now_authority as now
            exact_now=now.permits_successor(db,token=token,stage=stage,kind=kind,previous=previous)
            from tools.okx_overnight import f4journal_authority as journal
            exact_journal=journal.permits_successor(db,token=token,stage=stage,kind=kind,previous=previous)
            from tools.okx_overnight import f4full_authority as full
            exact_full=full.permits_successor(db,token=token,stage=stage,kind=kind,previous=previous)
            from tools.okx_overnight import f4gap_authority as gap
            from tools.okx_overnight import f4fit_authority as successor
            exact_gap=(successor.permits_successor(db,token=token,stage=stage,kind=kind,previous=previous)
                if successor.exists(db) else gap.permits_successor(db,token=token,stage=stage,kind=kind,previous=previous))
            from tools.okx_overnight import f4commission_authority as commission
            from tools.okx_overnight import f4r_context as context
            import os
            if os.environ.get(context.KEY) in context.SUCCESSOR_CONTEXTS:
                commission=context.authority_module(os.environ[context.KEY])
            exact_commission=commission.permits_successor(db,token=token,stage=stage,kind=kind,previous=previous)
            require(len(previous) < 3 or exact_m5 or exact_now or exact_journal or exact_full or exact_gap or exact_commission, 'F_THREE_NEW_STARTS_TOTAL')
            from tools.okx_overnight import f4r_authority
            from tools.okx_overnight import f4complete_m4_authority as m4
            require(not previous or (previous[-1][0] == 'FAILED'
                and previous[-1][1] in CORRECTIONS) or f4r_authority.permits_successor(
                    db, token=token, stage=stage, kind=kind, previous=previous)
                    or m4.permits_successor(db,token=token,stage=stage,kind=kind,previous=previous) or exact_m5 or exact_now or exact_journal or exact_full or exact_gap or exact_commission,
                'F_ONLY_SETTLED_TECHNICAL_CORRECTION')
        total, local = _totals(db), _totals(db, stage)
        for key in CAPS:
            total[key] += budget[key]; local[key] += budget[key]
        require(_limits(total,db=db) and _limits(local, stage, db=db), 'F_INCLUSIVE_REMAINING_CAPS')
        db.execute('INSERT INTO reservations VALUES(?,?,?,?,?,NULL,?,NULL,?,NULL,0,0)',
                   (token, stage, kind, source_sha, encoded(budget).decode(), 'PENDING', now_ms))
        db.execute('UPDATE meta SET last_ms=? WHERE id=1', (now_ms,))


def note_get(db, *, binding, token, now_ms):
    """Global per-request admission before transport, including failed GETs."""
    with transaction(db):
        row = _meta(db, binding, now_ms)
        item = db.execute('SELECT state,reserved,gets FROM reservations WHERE token=?',
                          (token,)).fetchone()
        require(item is not None and item[0] == 'PENDING', 'F_LIVE_GET_RESERVATION')
        require(item[2] < json.loads(item[1])['requests'], 'F_RESERVED_REQUEST_CAP')
        require(row[3] is None or now_ms-row[3] >= 1000, 'F_SHARED_ONE_GET_PER_SECOND')
        db.execute('UPDATE reservations SET gets=gets+1 WHERE token=?', (token,))
        db.execute('UPDATE meta SET last_ms=?,last_get_ms=? WHERE id=1', (now_ms, now_ms))


def note_response(db, *, binding, token, size, now_ms):
    require(type(size) is int and 0 <= size <= 2**63-1, 'F_EXACT_RESPONSE_BYTES')
    overrun = False
    with transaction(db):
        _meta(db, binding, now_ms)
        item = db.execute('SELECT state,reserved,response,gets FROM reservations WHERE token=?',
                          (token,)).fetchone()
        require(item is not None and item[0] == 'PENDING' and item[3] > 0,
                'F_LIVE_RESPONSE_AFTER_REQUEST')
        used = item[2]+size
        overrun = used > json.loads(item[1])['response_bytes']
        db.execute('UPDATE reservations SET response=? WHERE token=?', (used, token))
        db.execute('UPDATE meta SET last_ms=?,stop_reason=coalesce(stop_reason,?) WHERE id=1',
                   (now_ms, 'RESPONSE_OVERRUN' if overrun else None))
    require(not overrun, 'F_RESPONSE_OVERRUN_RETAINED_NO_NEXT_IO')


def settle(db, *, binding, token, actual, outcome, fault=None, now_ms,
           temp_peak_bytes=0):
    """Even late/overrun settlement is recorded; it NEVER renews authority."""
    actual = costs(**actual)
    require(outcome in {'PASS', 'FAILED', 'BLOCKED'} and
        (fault is None if outcome == 'PASS' else type(fault) is str and 0 < len(fault) <= 96),
        'F_EXPLICIT_TERMINAL_DISPOSITION')
    require(type(temp_peak_bytes) is int and temp_peak_bytes >= 0, 'F_EXACT_TEMP_MEASUREMENT')
    with transaction(db):
        meta = _meta(db, binding, now_ms, active=False)
        item = db.execute('SELECT stage,state,reserved,gets,response FROM reservations WHERE token=?',
                          (token,)).fetchone()
        require(item is not None and item[1] == 'PENDING', 'F_SETTLE_ONCE_ONLY')
        require(actual['requests'] >= item[3] and actual['response_bytes'] >= item[4],
                'F_CANNOT_REFUND_LIVE_REQUESTS_RESPONSES')
        reserved = json.loads(item[2])
        overrun = any(actual[k] > reserved[k] for k in CAPS)
        reason = meta[5]
        if fault in HARD_FAILURES:
            reason = fault
        elif now_ms >= effective_deadline(db)*1000:
            reason = reason or 'DEADLINE'
        elif overrun or temp_peak_bytes > TEMP_CAP:
            reason = reason or 'ACCOUNTING_OVERRUN'
        db.execute('UPDATE reservations SET actual=?,state=?,fault=?,ended_ms=? WHERE token=?',
                   (encoded(actual).decode(), outcome, fault, now_ms, token))
        if not _limits(_totals(db),db=db) or not _limits(_totals(db, item[0]), item[0], db=db):
            reason = reason or 'ACCOUNTING_OVERRUN'
        db.execute('UPDATE meta SET last_ms=?,temp_peak=?,stop_reason=? WHERE id=1',
                   (now_ms, max(meta[4], temp_peak_bytes), reason))


def status(db, *, binding, now_ms):
    """Consistent read-only snapshot. Never advances clocks or creates tables."""
    require(not db.in_transaction, 'F_STATUS_READ_TRANSACTION_ONLY')
    db.execute('BEGIN')
    try:
        meta = _meta(db, binding, now_ms, active=False)
        pending = db.execute("SELECT count(*) FROM reservations WHERE state='PENDING'").fetchone()[0]
        starts = {s: db.execute("SELECT count(*) FROM reservations WHERE stage=? AND kind='WORKER'",
                               (s,)).fetchone()[0] for s in STAGES}
        return dict(status='STOPPED_RETAINED' if meta[5] or now_ms >= effective_deadline(db)*1000
                    else 'PENDING_RESERVED' if pending else 'LEDGER_READY_NOT_WORKER_AUTHORITY',
            binding=meta[0], policy_sha256=meta[1], activated_epoch=ACTIVATED,
            deadline_epoch=effective_deadline(db), charged=_totals(db), caps=effective_caps(db),
            per_stage={s: _totals(db, s) for s in STAGES}, pending=pending,
            effective_stage_caps=effective_stages(db),
            new_worker_starts=starts, temp_peak_bytes=meta[4], stop_reason=meta[5],
            old_budgets_reset=False, new_a1_full_starts=0,
            worker_admitted=False, data_accepted=False, consumer_released=False,
            updater_commissioned=False, raw_deleted=0)
    finally:
        db.execute('ROLLBACK')
