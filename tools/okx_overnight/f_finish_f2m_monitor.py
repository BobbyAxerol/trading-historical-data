"""Monitor-safe F2 recovery components; no launcher, market writer or waiver.

The ORIGINAL core30 MonitorGate/monitor_health own pause/recovery/freshness.
This adapter bounds its input and persists only strict enum diagnostics plus
the exact bounded sample SHA. EventJournal fsyncs append-only private evidence;
persist callbacks used instead must synchronously do the same and return None.
Preflight is incremental/nonblocking: the controller schedules its own finite
polls. Controller hard guards/ACK refresh remain separate from worker gates.
"""
import datetime as dt
import hashlib
import json
import math
import os
from pathlib import Path
import re
import stat
import time

from collectors.okx.core30 import MonitorGate, monitor_health
from collectors.okx.numeric_archive import ArchiveError

SAMPLE_CAP = 64*1024
EVENT_CAP = 16*1024
JOURNAL_EVENTS = 512
JOURNAL_BYTES = 4*1024**2
STATUSES = frozenset(('pass','blocked','pass_with_accepted_waivers','UNKNOWN_STATUS'))
OPERATIONS = frozenset(('pass','blocked','pass_with_accepted_waivers','UNKNOWN_OPERATIONAL_STATUS'))
CHECKS = frozenset(('free_disk_low_water','free_inode_low_water','expected_heartbeats','discord_monitor_service',
    'collector_exit_alert','retry_rate_limit_alert','validation_repair_alert','rss_alert','backup_failure_alert',
    'UNKNOWN_CONTROL','UNRECOGNIZED_OPERATIONAL_STATUS'))
REASONS = frozenset(('MONITOR_TIME_NOT_FRESH','MONITOR_STATUS_NOT_PASS','MONITORED_CONTROLS_BLOCKED',
    'MONITOR_MISSING_OR_INVALID'))
SOURCE_STATES = frozenset(('CAPTURED','MISSING_OR_UNREADABLE','INVALID_OR_UNSTABLE','OVERSIZE'))
EVENTS = frozenset(('MONITOR_PAUSED','MONITOR_RECOVERED','MONITOR_TIMEOUT',
    'PREFLIGHT_OBSERVED','PREFLIGHT_REFUSED','PREFLIGHT_READY'))
SAMPLE_KEYS = frozenset(('healthy','reasons','age_seconds','updated_at','status','operational_status',
    'blocked_checks','source_sha256','source_bytes','source_state','observed_epoch'))
EVENT_KEYS = frozenset(('schema','event','waited_seconds','sample','preflight_observations','ready'))
SCHEMA = 'HMD_F2M_SANITIZED_MONITOR_EVENT_V1'


def require(ok, code):
    if not ok: raise ArchiveError(code)


def encoded(value):
    return json.dumps(value,sort_keys=True,separators=(',',':'),allow_nan=False).encode()


def number(value, *, low=0, high=10**12):
    require(type(value) in (int,float) and math.isfinite(value) and low <= value <= high,
            'F2M_FINITE_NONNEGATIVE_CLOCK_OR_DURATION')
    return value


def parse(raw):
    def pairs(items):
        doc = {}
        for key,value in items:
            if key in doc: raise ValueError('duplicate')
            doc[key] = value
        return doc
    def constant(value): raise ValueError('nonfinite')
    return json.loads(raw,object_pairs_hook=pairs,parse_constant=constant)


def stamp(value):
    require(type(value) is str and len(value) <= 64, 'F2M_BOUNDED_MONITOR_TIMESTAMP')
    try:
        updated = dt.datetime.fromisoformat(value)
        require(updated.tzinfo is not None, 'F2M_MONITOR_TIMESTAMP_REQUIRES_ZONE')
        epoch = number(updated.timestamp())
        return updated.astimezone(dt.timezone.utc).isoformat(), epoch
    except (ValueError,OverflowError,OSError):
        raise ArchiveError('F2M_INVALID_MONITOR_TIMESTAMP') from None


class _SnapshotPath:
    """Bounded stable read adapter for ORIGINAL monitor_health(path, now)."""
    def __init__(self,path):
        self.path = Path(path)
        require(self.path.is_absolute(), 'F2M_EXPLICIT_ABSOLUTE_MONITOR_PATH')
        self.sha = None; self.size = None; self.state = 'MISSING_OR_UNREADABLE'

    def read_text(self):
        self.sha = self.size = None; self.state = 'MISSING_OR_UNREADABLE'
        fd = None
        try:
            fd = os.open(self.path,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK)
            before = os.fstat(fd)
            if not stat.S_ISREG(before.st_mode) or before.st_nlink != 1:
                self.state = 'INVALID_OR_UNSTABLE'; raise OSError
            if not 0 < before.st_size <= SAMPLE_CAP:
                self.state = 'OVERSIZE'; raise OSError
            raw = bytearray()
            while len(raw) <= SAMPLE_CAP:
                block = os.read(fd,min(8192,SAMPLE_CAP+1-len(raw)))
                if not block: break
                raw.extend(block)
            if len(raw) > SAMPLE_CAP:
                self.state = 'OVERSIZE'; raise OSError
            self.sha = hashlib.sha256(raw).hexdigest(); self.size = len(raw)
            after = os.fstat(fd); named = self.path.stat(follow_symlinks=False)
            identity = lambda v:(v.st_dev,v.st_ino,v.st_size,v.st_mtime_ns,v.st_ctime_ns,v.st_nlink)
            if identity(before) != identity(after) or identity(after) != identity(named) or len(raw) != before.st_size:
                self.state = 'INVALID_OR_UNSTABLE'; raise OSError
            original = parse(raw)
            require(type(original) is dict, 'F2M_MONITOR_OBJECT')
            updated,_ = stamp(original.get('updated_at'))
            blocked = original.get('blocked_checks')
            require(type(blocked) is list and len(blocked) <= 32 and all(type(v) is str for v in blocked),
                    'F2M_BOUNDED_MONITOR_CHECK_ARRAY')
            checks = list(dict.fromkeys(v if v in CHECKS else 'UNKNOWN_CONTROL' for v in blocked))
            status = original.get('status'); status = status if type(status) is str and status in STATUSES else 'UNKNOWN_STATUS'
            operational = original.get('operational_status')
            operational = operational if type(operational) is str and operational in OPERATIONS else 'UNKNOWN_OPERATIONAL_STATUS'
            # Unknown/inconsistent operational status is never silently healthy.
            if operational == 'UNKNOWN_OPERATIONAL_STATUS' or operational == 'blocked' and not checks:
                checks.append('UNRECOGNIZED_OPERATIONAL_STATUS')
            self.state = 'CAPTURED'
            return encoded(dict(status=status,operational_status=operational,
                updated_at=updated,blocked_checks=checks)).decode()
        except (OSError,ValueError,TypeError,KeyError,UnicodeError,RecursionError,ArchiveError):
            if self.state not in {'OVERSIZE','MISSING_OR_UNREADABLE'} or self.sha is not None:
                self.state = 'INVALID_OR_UNSTABLE'
            raise OSError('F2M_SANITIZED_MONITOR_SAMPLE_UNAVAILABLE') from None
        finally:
            if fd is not None: os.close(fd)


def _safe_sample(path,health,now):
    return dict(healthy=health['healthy'],reasons=list(health['reasons']),
        age_seconds=health.get('age_seconds'),updated_at=health.get('updated_at'),
        status=health.get('status'),operational_status=health.get('operational_status'),
        blocked_checks=list(health.get('blocked_checks',[])),source_sha256=path.sha,
        source_bytes=path.size,source_state=path.state,observed_epoch=now)


def snapshot(path, *, now=time.time):
    """One <=64KiB original-health observation; never returns raw source fields."""
    current = number(now() if callable(now) else now)
    source = _SnapshotPath(path); health = monitor_health(source,current)
    return _safe_sample(source,health,current)


def _validate_event(event):
    require(type(event) is dict and set(event) == EVENT_KEYS and event['schema'] == SCHEMA
            and type(event['event']) is str and event['event'] in EVENTS and type(event['ready']) is bool
            and type(event['preflight_observations']) is int and 0 <= event['preflight_observations'] <= 512,
            'F2M_ONLY_EXACT_SANITIZED_DIAGNOSTIC_EVENT')
    number(event['waited_seconds'])
    sample = event['sample']
    require(type(sample) is dict and set(sample) == SAMPLE_KEYS and type(sample['healthy']) is bool
            and type(sample['reasons']) is list and all(type(v) is str and v in REASONS for v in sample['reasons'])
            and type(sample['blocked_checks']) is list and len(sample['blocked_checks']) <= 32
            and all(type(v) is str and v in CHECKS for v in sample['blocked_checks'])
            and type(sample['source_state']) is str and sample['source_state'] in SOURCE_STATES
            and (sample['status'] is None or type(sample['status']) is str and sample['status'] in STATUSES)
            and (sample['operational_status'] is None or type(sample['operational_status']) is str and sample['operational_status'] in OPERATIONS),
            'F2M_DIAGNOSTIC_ENUMS_NO_ARBITRARY_TEXT')
    number(sample['observed_epoch'])
    if sample['age_seconds'] is not None: number(sample['age_seconds'],low=-10**12)
    if sample['updated_at'] is not None:
        normalized,_ = stamp(sample['updated_at'])
        require(normalized == sample['updated_at'], 'F2M_ONLY_CANONICAL_TIMESTAMP_DIAGNOSTIC')
    require((sample['source_sha256'] is None and sample['source_bytes'] is None) or
            type(sample['source_sha256']) is str and re.fullmatch('[0-9a-f]{64}',sample['source_sha256'])
            and type(sample['source_bytes']) is int and 0 <= sample['source_bytes'] <= SAMPLE_CAP,
            'F2M_BOUNDED_EXACT_SAMPLE_HASH_NOT_RAW_BODY')
    require(len(encoded(event)) <= EVENT_CAP, 'F2M_BOUNDED_EVENT_SIZE')


class EventJournal:
    """Private append-only fsynced evidence, <=512 events/4MiB; never overwrite.

    One owner/controller per dedicated directory. Existing complete events are
    validated and retained on reopen. Partial/tampered/foreign files stop, not
    ignored/deleted. No latest pointer or raw monitor body is stored.
    """
    def __init__(self,directory):
        self.path = Path(directory)
        require(self.path.is_absolute(), 'F2M_EXPLICIT_PRIVATE_EVENT_DIRECTORY')
        self.path.mkdir(mode=0o700,parents=False,exist_ok=True)
        self.fd = os.open(self.path,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
        self.node = (os.fstat(self.fd).st_dev,os.fstat(self.fd).st_ino)
        self.count = self.bytes = 0
        try:
            self._check(); names = []
            with os.scandir(self.path) as entries:
                for entry in entries:
                    require(len(names) < JOURNAL_EVENTS, 'F2M_EVENT_JOURNAL_COUNT_CAP')
                    names.append(entry.name)
            for ordinal,name in enumerate(sorted(names)):
                require(re.fullmatch(f'{ordinal:06d}-[0-9a-f]{{64}}\\.json',name) is not None,
                        'F2M_NO_FOREIGN_OR_PARTIAL_DIAGNOSTIC_FILE')
                fd = os.open(name,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK,dir_fd=self.fd)
                try:
                    info = os.fstat(fd)
                    require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and info.st_uid == os.getuid()
                            and stat.S_IMODE(info.st_mode) == 0o600 and 0 < info.st_size <= EVENT_CAP,
                            'F2M_OWN_PRIVATE_REGULAR_DIAGNOSTIC_FILE')
                    raw = os.read(fd,EVENT_CAP+1)
                finally: os.close(fd)
                doc = parse(raw); _validate_event(doc)
                require(encoded(doc) == raw and hashlib.sha256(raw).hexdigest() == name[7:-5],
                        'F2M_ORIGINAL_COMPLETE_DIAGNOSTIC_HASH')
                self.count += 1; self.bytes += len(raw)
            require(self.bytes <= JOURNAL_BYTES, 'F2M_EVENT_JOURNAL_BYTE_CAP')
        except BaseException:
            self.close(); raise

    def _check(self):
        require(self.fd is not None, 'F2M_OPEN_DIAGNOSTIC_JOURNAL')
        opened = os.fstat(self.fd); named = self.path.stat(follow_symlinks=False)
        # The approved volume inherits SGID from its parent. 0700 and 2700
        # are equally owner-only. Reject sticky/setuid and group/other access;
        # never chmod away inherited ACLs or broaden permissions to pass.
        require(stat.S_ISDIR(named.st_mode) and opened.st_uid == named.st_uid == os.getuid()
                and opened.st_gid == named.st_gid == os.getgid()
                and stat.S_IMODE(opened.st_mode) == stat.S_IMODE(named.st_mode)
                and stat.S_IMODE(opened.st_mode) in (0o700,0o2700)
                and (opened.st_dev,opened.st_ino) == (named.st_dev,named.st_ino) == self.node,
                'F2M_ORIGINAL_PRIVATE_DIAGNOSTIC_DIRECTORY')

    def __call__(self,event):
        self._check(); _validate_event(event); raw = encoded(event)
        require(self.count < JOURNAL_EVENTS and self.bytes+len(raw) <= JOURNAL_BYTES,
                'F2M_DIAGNOSTIC_CAP_STOP_NO_OVERWRITE')
        name = f'{self.count:06d}-'+hashlib.sha256(raw).hexdigest()+'.json'
        fd = os.open(name,os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW,0o600,dir_fd=self.fd)
        try:
            written = 0
            while written < len(raw):
                chunk = os.write(fd,raw[written:])
                require(chunk > 0, 'F2M_COMPLETE_DIAGNOSTIC_WRITE_REQUIRED')
                written += chunk
            os.fsync(fd)
        finally: os.close(fd)
        os.fsync(self.fd)
        self.count += 1; self.bytes += len(raw)

    def close(self):
        if self.fd is not None: os.close(self.fd); self.fd = None
    def __enter__(self): return self
    def __exit__(self,*args): self.close()


def _event(persist,event,sample,*,waited=0,observations=0,ready=False):
    value = dict(schema=SCHEMA,event=event,waited_seconds=waited,sample=sample,
                 preflight_observations=observations,ready=ready)
    _validate_event(value)
    require(persist(parse(encoded(value))) is None, 'F2M_DURABLE_PERSIST_MUST_RETURN_NONE_NOT_GREEN_BOOLEAN')


class MonitorPause:
    """Original <=300s pause. Healthy quiet polls create no journal spam."""
    def __init__(self,path,*,persist,now=time.time,monotonic=time.monotonic,sleep=time.sleep,patience=300,poll=10):
        require(callable(persist) and callable(now) and callable(monotonic) and callable(sleep), 'F2M_REQUIRED_DURABLE_AND_CLOCK_PROVIDERS')
        number(patience,low=0.001,high=300); number(poll,low=0.001,high=10)
        self.source = _SnapshotPath(path); self.persist = persist
        self.now,self.monotonic,self.sleep = now,monotonic,sleep
        self.patience,self.poll = patience,poll; self.last = None; self.closed = False
        self.last_tick = None; self.observed_now = None

    def _clock(self):
        current = number(self.monotonic())
        require(self.last_tick is None or current >= self.last_tick, 'F2M_MONOTONIC_CLOCK_REGRESSION')
        self.last_tick = current; return current

    def _now(self):
        current = number(self.now())
        require(self.observed_now is None or current >= self.observed_now, 'F2M_WALL_CLOCK_REGRESSION')
        self.observed_now = current; return current

    def wait(self,*,hard_guard):
        require(not self.closed and callable(hard_guard), 'F2M_TERMINAL_MONITOR_GATE_NO_RETRY')
        def emit(value):
            sample = _safe_sample(self.source,value['monitor'],self.observed_now); self.last = sample
            waited = number(value.get('waited_seconds',0))
            if value['event'] == 'MONITOR_RECOVERED' and waited > self.patience:
                _event(self.persist,'MONITOR_TIMEOUT',sample,waited=waited)
                require(False,'F2M_RECOVERY_AFTER_BOUNDED_OUTAGE_STOP')
            _event(self.persist,value['event'],sample,waited=waited)
        def sleep(seconds):
            number(seconds,low=0.001,high=self.poll); before = self._clock()
            self.sleep(seconds)
            require(self._clock() > before, 'F2M_SLEEP_MUST_ADVANCE_MONOTONIC_CLOCK')
        engine = MonitorGate(self.source,emit,now=self._now,monotonic=self._clock,
            sleep=sleep,patience=self.patience,poll=self.poll)
        try:
            self._clock()  # Validate even a healthy quiet path's timer provider.
            engine.wait(hard_guard)
            self.last = _safe_sample(self.source,engine.last,self.observed_now)
            hard_guard()
        except BaseException:
            self.closed = True; raise


class Preflight:
    """Nonblocking >=3 distinct healthy updates AND >=120s observed window.

    observe() does not sleep. Caller schedules finite polls/deadline. Any bad,
    stale, future, regressing or malformed observation is durably refused before
    raising. A failed object is terminal; the caller never silently resets it.
    """
    def __init__(self,path,*,persist,now=time.time,monotonic=time.monotonic):
        self.path = Path(path); _SnapshotPath(self.path)
        require(callable(persist) and callable(now) and callable(monotonic), 'F2M_PREFLIGHT_REQUIRED_PROVIDERS')
        self.persist,self.now,self.monotonic = persist,now,monotonic
        self.first = self.tick = self.updated = self.first_updated = self.last_now = None
        self.observations = 0; self.closed = self.ready = False

    def observe(self,*,hard_guard):
        require(not self.closed and callable(hard_guard), 'F2M_TERMINAL_PREFLIGHT_NO_RETRY')
        try:
            hard_guard(); current = number(self.monotonic()); now = number(self.now())
            require(self.tick is None or current >= self.tick, 'F2M_PREFLIGHT_MONOTONIC_CLOCK_REGRESSION')
            require(self.last_now is None or now >= self.last_now, 'F2M_PREFLIGHT_WALL_CLOCK_REGRESSION')
            self.last_now = now; self.tick = current
            if self.first is None: self.first = current
            elapsed = number(current-self.first,high=300)
            sample = snapshot(self.path,now=now)
            updated = None if sample['updated_at'] is None else stamp(sample['updated_at'])[1]
            good = sample['healthy'] and 0 <= sample['age_seconds'] <= 180 and (self.updated is None or updated >= self.updated)
            if not good:
                _event(self.persist,'PREFLIGHT_REFUSED',sample,waited=elapsed,observations=self.observations)
                require(False,'F2M_PREFLIGHT_BAD_SAMPLE_DURABLY_RETAINED')
            if self.updated is None or updated > self.updated:
                if self.first_updated is None: self.first_updated = updated
                self.updated = updated; self.observations += 1
                _event(self.persist,'PREFLIGHT_OBSERVED',sample,waited=elapsed,observations=self.observations)
            ready = self.observations >= 3 and elapsed >= 120 and updated-self.first_updated >= 120
            if ready and not self.ready:
                _event(self.persist,'PREFLIGHT_READY',sample,waited=elapsed,observations=self.observations,ready=True)
            self.ready = ready; hard_guard()
            return dict(status='PREFLIGHT_READY' if ready else 'PREFLIGHT_WAITING',ready=ready,
                observations=self.observations,elapsed_seconds=elapsed,sample=sample)
        except BaseException:
            self.closed = True; raise
