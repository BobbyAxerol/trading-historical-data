"""Read-only bounded operations/coverage/capacity status; no network or writes."""
import hashlib
import json
from pathlib import Path
import sys
import time

REPO=Path('/srv/primus/src/historical-market-data');sys.path.insert(0,str(REPO))
from collectors.okx.liquidity_pilot.operations import assess
from collectors.okx.core30 import monitor_health
from tools.liquidity_pilot.okx_capacity_six_groups import measure

RUNTIME=Path('/srv/primus/historical-market-data')
PILOT=RUNTIME/'state/okx_historical/phase_eth_liquidity/20261111-v1'


def main():
    if sys.argv[1:]:raise SystemExit('no arguments; exact current finite pilot only')
    reg=json.loads((PILOT/'registration-monitor-r5.json').read_text());packet=reg['packet']
    progress=json.loads((PILOT/'progress.json').read_text())
    used=races=0
    for root in (PILOT,RUNTIME/'logs/okx_liquidity/20261111-v1'):
        for p in root.rglob('*'):
            try:
                if p.is_file():used+=p.stat().st_blocks*512
            except FileNotFoundError:
                # Writer atomic rename/log rotation; same64MiB safety buffer
                # as the finite worker, never assert a stable audit inventory.
                races+=1
    report=assess(progress,now_ms=int(time.time()*1000),
        original_started_ms=int(reg['recovery']['retained_started']*1000),
        history_seconds=packet['history_seconds'],live_seconds=packet['live_seconds'],
        request_caps=packet['request_caps'],network_cap=packet['download_bytes'],
        output_cap=packet['output_bytes'],actual_output_bytes=used)
    report['monitor']=monitor_health(RUNTIME/'state/monitoring/discord_monitor.json',time.time())
    if not report['monitor']['healthy']:
        report['issues'].append('DISCORD_MONITOR_BLOCKED');report['status']='BLOCKED'
    receipt=RUNTIME/'state/okx_historical/phase_liquidity_release/20261111-L-v3/publication.json'
    public=json.loads(receipt.read_text())
    authority=RUNTIME/'storage/_primus_metadata/release_manifest.json'
    report['public_release']=dict(status=public['status'],parts=public['parts'],rows=public['rows'],
        payload_bytes=public['payload_bytes'],prefix=public['prefix'],coverage=public['coverage_summary'],
        receipt_manifest_sha256=public['current_manifest_sha256'],
        actual_manifest_sha256=hashlib.sha256(authority.read_bytes()).hexdigest(),
        pending_at_release=public['pending_source_rows'],immutable_not_updated_by_pilot=True)
    report['capacity']=measure();report['actual_pilot_output_bytes']=used
    report['output_stat_rotation_races']=races
    report['current_container']='primus-hmd-eth-liquidity-20261111-v1-r5'
    print(json.dumps(report,sort_keys=True,indent=2))


if __name__=='__main__':main()
