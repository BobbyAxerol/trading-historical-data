"""DR3 finite publisher entry: bounded preparation before heavy imports.

--check is read-only. No execution clock/start is created on import or check;
--run-approved still requires genuine settled acceptance, quiescence, normal
slot, exact precommitted source/caps and all actual package/user/CAS gates.
"""
import sys
import time


def inside():
    from tools.okx_overnight.dr1_release_worker import inside as shared
    return shared(context='DR3')


def main():
    started, preparation = None, None
    if sys.argv[1:] == ['--run-approved']:
        started=time.time()
        from tools.okx_overnight.a1_dr2_control import preparation_limits
        preparation=preparation_limits()
    from tools.okx_overnight.dr1_release_control import main as shared
    return shared(context='DR3',started_epoch=started,preparation=preparation)


if __name__=='__main__':main()
