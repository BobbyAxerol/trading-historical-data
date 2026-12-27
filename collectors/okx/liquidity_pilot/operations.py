"""Read-only finite-pilot operations assessment. Never restarts or publishes.

RUNNING progress is not a process-liveness assertion. Released and privately
captured coverage remain independent, as do history and live deadlines.
"""
import datetime as dt


def assess(progress, *, now_ms, original_started_ms, history_seconds, live_seconds,
           request_caps, network_cap, output_cap, actual_output_bytes):
    issues=[]
    stamp=int(dt.datetime.fromisoformat(progress['updated_at']).timestamp()*1000)
    if not 0<=now_ms-stamp<=180000:issues.append('HEARTBEAT_STALE_OR_FUTURE')
    if progress.get('status')!='RUNNING':issues.append('PILOT_NOT_RUNNING')
    requests=progress['requests']
    if set(requests)-set(request_caps):raise ValueError('unknown request bucket')
    remaining={k:request_caps[k]-requests.get(k,0) for k in request_caps}
    if any(v<0 for v in remaining.values()):issues.append('REQUEST_CAP_EXCEEDED')
    network=progress['network_charged']
    if network<0 or network>network_cap:issues.append('NETWORK_CAP_EXCEEDED')
    if actual_output_bytes<0 or actual_output_bytes+64*1024**2>output_cap:
        issues.append('OUTPUT_CAP_OR_SAFETY_BUFFER')
    history_end=original_started_ms+history_seconds*1000
    live_end=original_started_ms+live_seconds*1000
    if progress.get('started_at_ms',original_started_ms)!=original_started_ms:
        issues.append('ORIGINAL_START_DRIFT')
    for key,expected in [('history_deadline_ms',history_end),('live_deadline_ms',live_end)]:
        if key in progress and progress[key]!=expected:issues.append('DEADLINE_DRIFT')
    if now_ms>=live_end:issues.append('LIVE_DEADLINE_REACHED')
    return dict(status='PASS_FINITE_PILOT_HEARTBEAT' if not issues else 'BLOCKED',issues=issues,
        process_liveness='REQUIRES_INDEPENDENT_CONTAINER_INSPECT',
        history_status='DEADLINE_REACHED_CHECKPOINT_RETAINED' if now_ms>=history_end else 'WINDOW_OPEN',
        history_remaining_ms=max(0,history_end-now_ms),live_remaining_ms=max(0,live_end-now_ms),
        requests_remaining=remaining,network_remaining_bytes=max(0,network_cap-network),
        output_remaining_bytes=max(0,output_cap-actual_output_bytes),
        pending_rows=progress['remaining_unmaterialized'],
        source_history=progress.get('primary_candle'),rfq_history=progress.get('rfq_history'),
        permanent_updater=False,automatic_restart=False,automatic_publication=False,
        raw_deletion_authorized=False)
