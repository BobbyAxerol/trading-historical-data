"""Scoped commissioning day amendment; no reset, import IO or global CAPS edit."""
import hashlib
import json
from tools.okx_overnight import f4now_authority as a
from tools.okx_overnight import f4r_context as c

TABLE='f4_finish_now_shared_authority_20261119'
DONE='f4_finish_now_commissioning_complete_20261119'
OBS='f4_finish_now_observations_20261119'
ORDER=('venue','eth-rest','eth-archive')

def exists(db,name):
    return db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",(name,)).fetchone() is not None

def selected():return __import__('os').environ.get(c.KEY) in c.NOW_CONTEXTS

def authenticated(db):
    rows=db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
    a.finite.require(len(rows)==1,'F4NOW_ONE_SHARED_AMENDMENT')
    raw,pin=rows[0]
    a.finite.require(isinstance(raw,str) and len(raw.encode())<=16384
        and hashlib.sha256(raw.encode()).hexdigest()==pin,'F4NOW_SHARED_AMENDMENT_HASH')
    value=json.loads(raw)
    a.finite.require(set(value)=={'authority','finite_authority_sha256'},'F4NOW_SHARED_AMENDMENT_FIELDS')
    a.validate(value['authority']);a.finite.digest(value['finite_authority_sha256'])
    a.finite.require(hashlib.sha256(a.finite.encoded(value['authority'])).hexdigest()
        ==value['finite_authority_sha256'],'F4NOW_SHARED_JOINS_EXACT_FINITE_AUTHORITY')
    return value

def caps(db,*,now_ms,base):
    if not selected() or not exists(db,TABLE):return dict(base)
    authenticated(db)
    if a.FIRST*1000<=now_ms<a.DEADLINE*1000 and not exists(db,DONE):return dict(a.DAY_CAPS)
    return dict(base)

def install(db,receipt):
    a.validate(receipt['authority'])
    a.finite.require(hashlib.sha256(a.finite.encoded(receipt['authority'])).hexdigest()==receipt['sha256']
        and not exists(db,TABLE),'F4NOW_ONE_SHARED_EXACT_AUTHORITY')
    from tools.okx_overnight.f4r_authority import immutable_record
    with a.finite.transaction(db):
        immutable_record(db,TABLE,dict(authority=receipt['authority'],finite_authority_sha256=receipt['sha256']))
        db.execute('CREATE TABLE '+OBS+'(mode TEXT PRIMARY KEY,body TEXT NOT NULL,sha256 TEXT NOT NULL)')
        db.execute('CREATE TRIGGER '+OBS+'_no_update BEFORE UPDATE ON '+OBS+" BEGIN SELECT RAISE(ABORT,'immutable observation'); END")
        db.execute('CREATE TRIGGER '+OBS+'_no_delete BEFORE DELETE ON '+OBS+" BEGIN SELECT RAISE(ABORT,'immutable observation'); END")

def observed(db):
    if not exists(db,OBS):return {}
    authenticated(db);result={}
    for mode,raw,pin in db.execute('SELECT mode,body,sha256 FROM '+OBS):
        a.finite.require(mode in ORDER and len(raw.encode())<=65536
            and hashlib.sha256(raw.encode()).hexdigest()==pin,'F4NOW_IMMUTABLE_OBSERVATION_HASH')
        result[mode]=json.loads(raw)
    return result

def wanted(db):
    seen=observed(db)
    return next((mode for mode in ORDER if mode not in seen),None)

def lease_end(db,*,now_ms,ordinary_end):
    if not selected() or not exists(db,TABLE) or exists(db,DONE):return ordinary_end
    authenticated(db)
    return min(ordinary_end,a.DEADLINE*1000) if now_ms<a.DEADLINE*1000 else ordinary_end
