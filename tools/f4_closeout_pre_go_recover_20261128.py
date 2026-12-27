"""One exact pre-GO resource refusal; keep the failed receipt byte for byte."""
import math
import os
from pathlib import Path
import subprocess
import time

from tools import f4_cpu_chain_20261126 as chain
from tools.okx_overnight import f4closeout28 as a, f_finish_budget as f
from tools.okx_overnight.authority import exclusive_json

STOP='46c595b9f27cd13595b63f50e7e58cafed9f26179f674871eaed1af2a822a38f'
EXPECTED=dict(action='native_b',epoch=1795870667.455067,
    message='F4C28_MEMORY_DISK_OR_INODE_FLOOR',status='STOP_RETAINED_NO_RETRY')


def main():
    chain.owner();a.clock(time.time())
    folder=chain.FOLDER;root=chain.ROOT;stop=folder/'STOP.json'
    archived=folder/'native_b-pre-GO-resource-STOP-retained.json'
    witness=folder/'native_b-pre-GO-resource-recovery.json'
    f.require(not archived.exists() and not witness.exists()
        and chain.sha(chain.read(stop))==STOP and chain.doc(stop)==EXPECTED,
        'F4C28_ONE_EXACT_UNADMITTED_REFUSAL')
    f.require(not any(p.exists() for p in (folder/'native_b-entry.json',
        folder/'native_b-queue-result.json',root/'action-native_b-intent.json',
        root/'native-145-1g/native-start-intent.json',root/'memory-native_b.json')),
        'F4C28_NATIVE145_WAS_NEVER_ADMITTED')
    exact='primus-hmd-f4-production18-native-145-1g'
    containers=subprocess.check_output(['sudo','-n','docker','ps','-a',
        '--filter','name='+exact,'--format','{{.Names}}'],timeout=10)
    f.require(exact not in containers.decode().splitlines(),'F4C28_NO_DOCKER145_START')
    f.require(chain.resource_ready(),'F4C28_KEEP_ALL_ORIGINAL_RESOURCE_FLOORS')
    a.ram_clock(**dict(zip(('first','end','now'),(chain.doc(root/'resource-admission-attempt.json')['epoch'],
        chain.doc(root/'resource-admission-attempt.json')['end_epoch'],time.time()))))
    elapsed=math.ceil(time.time()-EXPECTED['epoch'])
    f.require(chain.wait_remaining(chain.charges()+[elapsed])>=40,'F4C28_KEEP_WAIT_AND_NEW_SAMPLE_BUDGET')
    f.require(Path(__file__).resolve().read_bytes()==subprocess.check_output(
        ['git','show','HEAD:tools/f4_closeout_pre_go_recover_20261128.py'],timeout=10),
        'F4C28_COMMITTED_PRE_GO_CLASSIFIER')
    # The terminal classification was overly broad: the failure was a RAM
    # admission check before the launcher, Docker, action intent or GO.
    exclusive_json(witness,dict(status='RECLASSIFIED_PRE_GO_RESOURCE_REFUSAL',
        stopped_sha256=STOP,retained_name=archived.name,provider_requests=0,
        new_holds=0,old_costs_reset=False,starts_consumed_by_refusal=0))
    exclusive_json(folder/'native_b-recovery-wait-debit.json',
        dict(wait_seconds_upper=elapsed,go=False,epoch=time.time()))
    os.rename(stop,archived)
    f.require(chain.sha(chain.read(archived))==STOP,'F4C28_RETAINED_SAME_STOP_BYTES')
    return chain.closeout_main(['closeout','native_b'])


if __name__=='__main__':raise SystemExit(main())
