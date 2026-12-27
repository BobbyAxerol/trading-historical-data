"""New DR3 uses the existing supervisor/worker with an explicit frozen context."""
def inside():
    from tools.okx_overnight import a1_dr3
    from tools.okx_overnight.a1_dr2_worker import inside as shared_inside
    shared_inside(context=a1_dr3)


if __name__=='__main__':
    from tools.okx_overnight.a1_dr2_control import run
    raise SystemExit(run(context='tools.okx_overnight.a1_dr3'))
