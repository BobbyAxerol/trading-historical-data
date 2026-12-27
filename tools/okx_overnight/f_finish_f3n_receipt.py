"""Bounded exact-unit F3 JSON framing; keep systemd terminal evidence."""
import json
from collectors.okx.venue_bars import require
from tools.okx_overnight.native_unit_receipt import unique_pairs

def parse(raw,*,unit):
    require(type(raw) is bytes and 0<len(raw)<=1024**2,'F3N_BOUNDED_USER_UNIT_LOG')
    lines=raw.decode('utf-8').splitlines()
    require(lines[0]=='Running as unit: '+unit and
        lines.count('Finished with result: success')==1 and
        lines.count('Main processes terminated with: code=exited/status=0')==1,
        'F3N_ACTUAL_EXACT_USER_UNIT_TERMINAL')
    bodies=[line for line in lines if line.startswith('{')]
    require(len(bodies)==1,'F3N_SINGLE_USER_JSON')
    value=json.loads(bodies[0],object_pairs_hook=unique_pairs)
    require(value.get('status')=='ACTUAL_F3_USER_QUERY_PASS_REQUIRES_HOST_TERMINAL',
        'F3N_EXACT_USER_QUERY_STATUS')
    return value
