"""Parse exactly one structured child receipt, not systemd's trailer."""
import json
from collectors.okx.venue_bars import require

def unique_pairs(pairs):
    value={}
    for key,item in pairs:
        require(key not in value,'NATIVE_RECEIPT_DUPLICATE_JSON_KEY')
        value[key]=item
    return value

def parse(raw, *, unit):
    require(type(raw) is bytes and 0<len(raw)<=2*1024**2,'NATIVE_RECEIPT_LOG_BOUND')
    lines=raw.decode('utf-8').splitlines()
    require(lines[0]=='Running as unit: '+unit and
        lines.count('Finished with result: success')==1 and
        lines.count('Main processes terminated with: code=exited/status=0')==1,
        'NATIVE_RECEIPT_EXACT_OWN_UNIT_TERMINAL')
    bodies=[line for line in lines if line.startswith('{')]
    require(len(bodies)==1,'NATIVE_RECEIPT_EXACTLY_ONE_JSON')
    value=json.loads(bodies[0],object_pairs_hook=unique_pairs)
    require(type(value) is dict and value.get('status')=='ACTUAL_F2_USER_PROBE_PASS_NOT_PUBLICATION',
            'NATIVE_RECEIPT_EXACT_USER_STATUS')
    return value
