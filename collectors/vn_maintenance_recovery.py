"""One-use VN-M1 recovery grant; ordinary future daily cycles are unchanged."""
import json
from pathlib import Path
import resource
import signal
import time

ROOT = Path('/app/releases/vn-daily-maintenance-retry/20261121-v1')
STATE = Path('/app/state/maintenance/vn_m1_20261121')
ACTIVE = None


def pending(report, end):
    path = ROOT / 'authority.json'
    if not path.is_file() or (STATE / 'claimed.json').exists():
        return False
    grant = json.loads(path.read_text())
    return (time.time() < grant['deadline_epoch'] - 240 and
            report.get('status') == 'requires_repair' and
            report.get('requested_end') == end == grant['end'])


def counters():
    usage = resource.getrusage(resource.RUSAGE_SELF)
    io = dict(line.split(': ') for line in Path('/proc/self/io').read_text().splitlines())
    return dict(cpu=usage.ru_utime + usage.ru_stime,
                read=int(io['rchar']), output=int(io['wchar']))


class RecoveryLimit(RuntimeError):
    pass


class Guard:
    def __init__(self, grant):
        self.grant = grant
        self.start = counters()
        self.attempts = 0
        self.response = 0
        self.current = None
        self.history = []

    def check(self):
        now = counters()
        if (time.time() >= self.grant['deadline_epoch'] - 60 or
                now['cpu'] - self.start['cpu'] >= 440 or
                now['read'] - self.start['read'] >= 7 * 1024**3 or
                now['output'] - self.start['output'] >= 896 * 1024**2):
            raise RecoveryLimit('VN-M1 finite resource/time cap')

    def symbol(self, symbol, done):
        self.check()
        if symbol not in self.grant['failed_symbols'] or symbol in self.grant['done']:
            raise RecoveryLimit('VN-M1 symbol outside approved remaining set')
        if any(done.get(k) != v for k, v in self.grant['done'].items()):
            raise RecoveryLimit('VN-M1 completed prefix changed')
        self.current = symbol

    def send(self, original, session, request, **kwargs):
        self.check()
        body = request.body
        if isinstance(body, bytes):
            body = body.decode()
        payload = json.loads(body or '{}')
        if (request.method != 'POST' or
                request.url != 'https://trading.vietcap.com.vn/api/chart/OHLCChart/gap-chart' or
                payload.get('symbols') != [self.current] or
                payload.get('timeFrame') != 'ONE_DAY' or self.current is None):
            raise RecoveryLimit('VN-M1 denies unapproved network request')
        if self.attempts >= self.grant['request_limit'] or self.response >= 127 * 1024**2:
            raise RecoveryLimit('VN-M1 request/response cap')
        # Charge before transport; failed calls are not refunded.
        self.attempts += 1
        now = time.monotonic()
        self.history = [t for t in self.history if now - t < 60]
        if len(self.history) >= 18:
            raise RecoveryLimit('VN-M1 rate cap')
        self.history.append(now)
        kwargs.update(stream=True, allow_redirects=False, timeout=30)
        response = original(session, request, **kwargs)
        pieces = []
        size = 0
        try:
            for chunk in response.iter_content(65536):
                self.check()
                size += len(chunk)
                self.response += len(chunk)
                if size > 1024**2 or self.response > 128 * 1024**2:
                    raise RecoveryLimit('VN-M1 bounded response exceeded')
                pieces.append(chunk)
            response._content = b''.join(pieces)
            response._content_consumed = True
            return response
        finally:
            response.close()


def check_symbol(symbol, done):
    if ACTIVE is not None:
        ACTIVE.symbol(symbol, done)


def run(job, logger, heartbeat):
    """Reserve once before IO. No failed/expired grant can be reused on restart."""
    global ACTIVE
    import requests
    grant = json.loads((ROOT / 'authority.json').read_text())
    if time.time() >= grant['deadline_epoch'] - 240:
        raise RecoveryLimit('VN-M1 insufficient remaining fixed window')
    STATE.mkdir(parents=True, exist_ok=True)
    with (STATE / 'claimed.json').open('x') as stream:
        json.dump(dict(epoch=time.time(), prior_failed_cycle_retained=True), stream)
        stream.flush()
        import os
        os.fsync(stream.fileno())
    ACTIVE = guard = Guard(grant)
    original_send = requests.sessions.Session.send
    original_beat = heartbeat.beat
    old_alarm = signal.getsignal(signal.SIGALRM)
    old_prof = signal.getsignal(signal.SIGPROF)

    def stop(*unused):
        raise RecoveryLimit('VN-M1 hard CPU/wall stop')

    def beat(*args, **kwargs):
        guard.check()
        return original_beat(*args, **kwargs)

    signal.signal(signal.SIGALRM, stop)
    signal.signal(signal.SIGPROF, stop)
    signal.setitimer(signal.ITIMER_REAL, max(1, grant['deadline_epoch'] - time.time() - 60))
    signal.setitimer(signal.ITIMER_PROF, 440)
    requests.sessions.Session.send = lambda session, request, **kw: guard.send(original_send, session, request, **kw)
    heartbeat.beat = beat
    result = None
    failure = None
    try:
        result = job(logger, heartbeat)
        guard.check()
        return result
    except BaseException as exc:
        failure = type(exc).__name__
        raise
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.setitimer(signal.ITIMER_PROF, 0)
        signal.signal(signal.SIGALRM, old_alarm)
        signal.signal(signal.SIGPROF, old_prof)
        heartbeat.beat = original_beat
        requests.sessions.Session.send = original_send
        ACTIVE = None
        final = counters()
        receipt = dict(status=result.get('status') if result else 'requires_repair',
                       error_type=failure, requests=guard.attempts,
                       response_bytes=guard.response, updated_epoch=time.time(),
                       consumed={k: final[k] - guard.start[k] for k in final},
                       prior_failed_cycle_retained=True, recovery_attempt=2,
                       no_second_current_day_recovery=True)
        with (STATE / 'cycle-result.json').open('x') as stream:
            json.dump(receipt, stream, indent=2, sort_keys=True)
