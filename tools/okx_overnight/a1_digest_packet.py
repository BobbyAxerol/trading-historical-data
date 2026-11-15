"""Finite paired measurement under the existing ordered A1 goal, not DR3 retry."""
from pathlib import Path

from collectors.okx.nonbook_t1 import require

MIB,GIB=1024**2,1024**3
PACKET='A1-M2-20261115'
ENTRY_MODULE='tools.okx_overnight.a1_digest_control'
REPO=Path('/srv/primus/src/historical-market-data')
RUNTIME=Path('/srv/primus/historical-market-data')
RUN=RUNTIME/'state/okx_historical/phase_h06_acceptance/20261115-A1-M2-v1'
NAME='primus-hmd-okx-a1-m2-20261115'
UNIT=NAME+'.service'
SOURCE_PACKET=REPO/'configs/okx_a1_m2_20261115.json'
PREP_STARTED=1794713759  # 15Nov03:35:59UTC, not renewed by queue/worker start
DEADLINE=1794763840  # original full-A1 master deadline,15Nov17:30:40UTC
CAPS=dict(cpu_seconds=600,read_bytes=GIB,temp_bytes=128*MIB,output_bytes=32*MIB)
PREP_CPU,CONTROLLER_CPU=240,120
PREP_READ,CONTROLLER_READ=256*MIB,128*MIB
WORKER_WALL=900
MANIFEST='754bb1421bd7b48b7f0c3a67a688ad4db94cba66fd06659f6296485108cf7284'
NORM_ROOT=RUNTIME/'state/okx_historical/phase_h06_acceptance/20261114-A1-NORM1-v1'
NORM_PIN='a2487457a684fed53a622a2b685ea5fd9cd291882680976b3d80f138c01ae0f7'
DR3_ROOT=RUNTIME/'state/okx_historical/phase_h06_acceptance/20261114-A1-DR3-v1'
DR3_PINS={'out/terminal.json':'8afefcb023bf4f0d0e79a29e222a6017ee3bf92d51d9da6039c459209af80541',
    'completion.json':'63721d7f0624e5108a1277c69f1f88ed1badfcb50903e12b5c7ad82f4191b05c'}
PRIOR=dict(cpu_seconds=74404.365589,new_read_bytes=70079855204,
    older_known_read_lower_bound_bytes=703834662837,older_read_tail='UNKNOWN_RETAINED',
    temp_bytes=53144432640,output_bytes=529100800)
V06_ID='95d807847a42d4ce13f338b7c9731a19f4b4c7baba5ff9f8ca27e3dfae70b39d'
V06_UNIT='primus-hmd-okx-v06-source-audit-20261115-r2.service'
TESTS=['tests.test_okx_a1_prepared_digest','tests.test_okx_a1_digest_measurement',
    'tests.test_okx_overnight_a1_exact','tests.test_okx_a1_normalization',
    'tests.test_okx_a1_digest_packet']
GROUPS={'1/FUTURES/ETH-USD','1/OPTION/ETH-USD','1/SPOT/BETH-ETH',
    '1/SPOT/ETH-USDT','1/SWAP/ETH-USD','1/SWAP/ETH-USDT',
    '2/FUTURES/ETH-USD','2/OPTION/ETH-USD'}


def policy():
    return dict(packet=PACKET,prep_started_epoch=PREP_STARTED,hard_deadline_epoch=DEADLINE,
        caps=CAPS,prep_cpu_debit=PREP_CPU,controller_cpu_reserve=CONTROLLER_CPU,
        read_debit=PREP_READ+CONTROLLER_READ,worker_wall_seconds=WORKER_WALL,
        manifest_sha256=MANIFEST,norm_registration_sha256=NORM_PIN,
        dr3_receipt_pins=DR3_PINS,prior_costs=PRIOR,max_starts=1,retries=0,
        network_gets=0,original_db_access=False,measurement_db_access=False,
        publish=False,prior_budgets_reset=False)


def admission(now):
    require(type(now) in (int,float) and PREP_STARTED<=now<DEADLINE-WORKER_WALL-60,
        'M2_ORIGINAL_MASTER_FULL_WINDOW')
    require(PRIOR['cpu_seconds']+CAPS['cpu_seconds']<=110000
        and PRIOR['new_read_bytes']+CAPS['read_bytes']<=256*GIB
        and PRIOR['temp_bytes']+CAPS['temp_bytes']<=128*GIB
        and PRIOR['output_bytes']+CAPS['output_bytes']<=24*GIB,
        'M2_OLD_FULL_COSTS_NO_RESET_OR_INCREASE')


def selected(value):
    require(type(value) is list and len(value)==8
        and {item['group'] for item in value}==GROUPS
        and sum(item['part']['rows'] for item in value)==77089,
        'M2_EXACT_EIGHT_WHOLE_PART_DENOMINATOR')
    for item in value:
        a,part=item['artifact'],item['part'];relative=Path(a['relative'])
        require(not relative.is_absolute() and '..' not in relative.parts
            and str(Path('/t1')/relative)==a['root']
            and type(part['rows']) is int and 0<part['rows']<=65536
            and type(part['bytes']) is int and 0<part['bytes']<=16*MIB,
            'M2_FIXED_BOUNDED_CAPTURE_RELATIVE_PATH')
    return value


def predecessor(value,actual):
    state=actual['State']
    require(actual['Id']=='ed0f49a5a7ab04edee506549439adc5a2ad966501abd8d5771a63f9336f5bd95'
        and state['Status']=='exited' and not state['Running'] and state['Pid']==0
        and state['ExitCode']==1 and state['OOMKilled'] is False
        and actual['RestartCount']==0,'M2_AUTHENTIC_STOPPED_DR3_NOT_ACCEPTED')
    charged=value['cpu_seconds_charged']
    require(charged==PRIOR['cpu_seconds'],'M2_AUTHENTIC_CUMULATIVE_CPU')
    return dict(costs=PRIOR,dr3_accepted=False,prior_starts_consumed=True)
