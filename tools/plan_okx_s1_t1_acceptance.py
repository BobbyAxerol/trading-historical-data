"""Read-only completion/quota gate; no run/wait/retry/publish mode."""
import json
import subprocess
import time

from collectors.okx.nonbook_completion import R3_ID,inspect_completion,observation
from tools.run_okx_nonbook_t1_20261112 import OUTPUT


def main():
    document=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',R3_ID],text=True,timeout=10))[0]
    result=inspect_completion(OUTPUT,observation(document),now=time.time(),guard=lambda:None)
    print(json.dumps(result,sort_keys=True,indent=2))


if __name__=='__main__':main()
