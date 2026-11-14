"""Explicit owner-approved R2 generation, not a renewal of withdrawn R1.

Reuse the corrected engine through explicit immutable source context. No
monkeypatch, environment-selected source, native fallback or old-receipt edit.
"""
import json
import sys

from tools.okx_overnight import n2_r1 as engine

PACKET_ID = 'N2-R2'
STARTED, DEADLINE = 1794630528, 1794633228  #11:28:48–12:13:48 VN14Nov2026.
RUN = (engine.n.RUNTIME/'state/okx_historical/phase_n2_recovery/20261114-R2-v1').resolve()
APPROVAL_ENV = 'PRIMUS_HMD_N2_R2_APPROVED'
OWNER_REPLY = 'Duuyệt hết nhé: Phạm vi N2-R2; fixture offline PASS mới đo A1 đúng 8 nhóm/16 selectors cũ; 2CPU/4GiB,45phút,1200CPU-s,16GiBread,2GiBtemp,1GiBoutput,tối đa2starts,khôngretry.'
SOURCE_ROOT = 'tools/okx_overnight/n2_r2.py'
ENTRYPOINT = 'tools.okx_overnight.n2_r2'
PROPOSAL = 'OKX_N2_R2_EXECUTION_20261114.md'
PROPOSAL_COMMIT = 'OWNER_EXACT_CHAT_APPROVAL_20261114'
TESTS = [*engine.TESTS,'tests.test_okx_n2_r2']


def predecessor():
    path = engine.RUN/'completion.json'
    pin = '687dc6f16c9c6bad43c8106b4f8b73286015a04d2c5cef48a3b4a55eba88ecec'
    engine.require(engine.sha(path)==pin, 'R2_EXACT_RETAINED_R1_COSTS')
    value = json.loads(path.read_bytes())
    engine.require(value['status']=='R1_STOP_NO_RETRY' and len(value['container_ids'])==1
        and value['network_requests']==0 and not value['consumer_released'], 'R2_PREDECESSOR_NOT_RESET')
    return dict(path=str(path),sha256=pin,debits=dict(cpu_seconds=value['cpu_seconds_charged'],
        read_bytes=value['read_bytes_charged'],output_bytes=value['output_bytes'],temp_bytes=value['temp_bytes']),
        cost_basis='RETAIN_FULL_CONSERVATIVE_MISSING_ACCOUNTING_DEBIT_NOT_OBSERVED_WORKER_USAGE')


def inside(mode):
    return engine.inside(mode,context=sys.modules[__name__])


if __name__ == '__main__':
    raise SystemExit(engine.control(context=sys.modules[__name__]))
