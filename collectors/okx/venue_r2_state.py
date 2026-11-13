"""Exact ONE V02-R2 authority inputs/accounting, not an execution grant."""
import json
import time

from .client import public_get
from .numeric_archive import atomic_json,sha
from .venue_bars import require
from .venue_recovery import PINS as ORIGINAL_PINS,ResumeTransport,DEADLINE

MIB=1024**2
PRIOR_CPU=240
PREP_CPU=60
RUNTIME_CPU=1500
OLD_READ_DEBIT=100*MIB  # >=98338364old audit + post-stop diagnosis/candidate reads.
HOST_READ_DEBIT=48*MIB  # Includes failed admission preflight; NO read-counter reset.
READ_CAP=256*MIB
BUDGET=dict(attempts=384,response_bytes=5237802,unknown_reserved_bytes=0)
BABY='5552dc3ea64dfbfc69623a5019d936702e77d7f28b82c29ec6eca9c7150abe8f'
PENDING={
    '097513dd68e71891c655ea7ce1f6eb83c218a73d49e749e0b401e2cc26cda7d7':'bceaece3569d35b628d4c27301de39aa75e67bf1d26b16b668d44b8d9eff7edc',
    BABY:'a20a925916858686b7489bfa3c54d274b1255e079377bcaa7963291545f83fc5',
    '6707be427ba50ec53c0b339f53c5160723d9102cf840b6469a98140b9ba971ff':'41f18bb50c37a7240ea1bc04c58a8f025917c357e6f26933dcdcd83976f68ac0',
    'e203ddf3196808b69827a701636074938c6d98d263e7708b7e0797c2a7f9e9f3':'2c9ba914160d2e17c774134dd9e1387298933a107e26952ada1eb984796a2d8e',
    'e2fba4aedb293b9702aeb4f2fd5377e7d97fcb36a2d281289cf0bef8e9b53543':'42b1f4780935af5c7c6bce49f498bbc666ce7d7f2396dbbfa7ac9e27803828ba',
}
QUARANTINE={
    '097513dd68e71891c655ea7ce1f6eb83c218a73d49e749e0b401e2cc26cda7d7':'f9768cf185aab2e77de35878d449b03588766778a09ff72c75bafbcb267fce09',
    '6707be427ba50ec53c0b339f53c5160723d9102cf840b6469a98140b9ba971ff':'baa5bf512b64ced2e2e55e2c47b79778c522def7133085e8cf1b5920ca3e4787',
    'e203ddf3196808b69827a701636074938c6d98d263e7708b7e0797c2a7f9e9f3':'2f20080a0554e8462feae2c730a1460c24c403724e4b411d2c9db5b61df88bf2',
    'e2fba4aedb293b9702aeb4f2fd5377e7d97fcb36a2d281289cf0bef8e9b53543':'30042df807ee1c4e408fd42407f9664115919409a0a779c8f59a342003466027',
}
PINS={**{k:v for k,v in ORIGINAL_PINS.items() if k!='journal/journal.sqlite'},
    'journal/journal.sqlite':'cc517048984b3740fe88ee50845c71bf01bd004a76eb7383d13c03c440cefd77',
    'recovery-r/budget.json':'f748fbe076bb2b5676b858436c26fe7992f50cbd887a675e1808f3b7f7a2571e',
    'recovery-r/result.json':'7b24d36fe72a34a1a4a3f266c3fad88bb1919efad8ee4f443ce1ced642e35486',
    'recovery-r/registration.json':'614b7d60ff16a634eecd1683832b3cbfedb248f134728046d4579afa9afaa926',
    'recovery-r/source.zip':'5d27725ccaa558feb832159e83a31f6eff0e496afb8ef53f3603c2a2a066c6cc',
    'recovery-r/prefix-audit.json':'dcb725a76f42f33d697c24a7d3dad937bdc3efe14229470e708723e549eaf658',
    **{f'recovery-r/quarantine/{key}.json':value for key,value in QUARANTINE.items()},
    **{f'journal/{key}/page-000000.json':value for key,value in PENDING.items()},
}


def verify_inputs(root):
    count=0
    for name,pin in PINS.items():
        path=root/name
        require(not path.is_symlink() and path.stat().st_size<=16*MIB,'V02R2_SAFE_INPUT')
        count+=path.stat().st_size;require(sha(path)==pin,'V02R2_PIN_DRIFT:'+name)
    require(json.loads((root/'recovery-r/budget.json').read_bytes())==BUDGET,'V02R2_SETTLED_COSTS')
    require(json.loads((root/'registration.json').read_bytes())['deadline_epoch']==DEADLINE,'V02R2_OLD_DEADLINE')
    result=json.loads((root/'recovery-r/result.json').read_bytes())
    require(result['failure']==dict(type='ArrowInvalid',message='Rescaling Decimal128 value would cause data loss')
        and result['cpu_seconds_charged']<PRIOR_CPU,'V02R2_EXACT_PREDECESSOR_STOP')
    wal=root/'journal/journal.sqlite-wal'
    require(not wal.exists() or (not wal.is_symlink() and wal.stat().st_size==0),'V02R2_UNSETTLED_WAL')
    return count


def retained_quarantines(root,journal):
    result={}
    for binding in QUARANTINE:
        doc=json.loads((root/f'recovery-r/quarantine/{binding}.json').read_bytes());state=journal.state(binding)
        require(doc['binding']==binding and doc['raw_sha256']==PENDING[binding]
            and doc['cursor_unchanged']==state['cursor'] and doc['committed_pages_unchanged']==state['pages']
            and doc['series']==state['series'] and not doc['cursor_advanced']
            and not doc['consumer_released'],'V02R2_RETAINED_QUARANTINE_DRIFT')
        result[binding]=doc
    return result


class R2Transport(ResumeTransport):
    def __init__(self,root,guard,*,prior,get=public_get,clock=time.monotonic,sleep=time.sleep):
        require(prior==BUDGET,'V02R2_NETWORK_NO_RESET')
        require(not (root/'budget.json').exists(),'V02R2_TRANSPORT_ONE_USE')
        self.root,self.guard,self.get,self.clock,self.sleep=root,guard,get,clock,sleep
        self.state=dict(prior);self.allowed={};self.last=clock()
        (root/'responses').mkdir();atomic_json(root/'budget.json',self.state)
