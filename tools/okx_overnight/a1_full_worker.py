"""Named frozen offline entrypoint, fixture first and one full A1 only."""
from pathlib import Path
from contextlib import ExitStack
import fcntl

from collectors.okx.nonbook_t1 import require
from tools.okx_overnight import a1_full as context


def inside(mode):
    require(mode in {'fixture','full'},'FULL_A1_TWO_NAMED_MODES_ONLY')
    if mode=='fixture':
        from tools.okx_overnight.n2_r1 import inside as fixture
        with ExitStack() as stack:
            for path in ('/locks/maintenance__single_heavy.lock',*[f'/lease-{i}.lock' for i in range(4)]):
                handle=stack.enter_context(Path(path).open('r+'))
                fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
            return fixture(mode,context=context)
    from tools.okx_overnight.n204_offline_profile import kernel_facts
    from tools.okx_overnight.authority import exclusive_json
    from tools.okx_overnight.n02_worker import main
    exclusive_json(Path('/n/full-kernel.json'),kernel_facts())
    return main(context=context)
