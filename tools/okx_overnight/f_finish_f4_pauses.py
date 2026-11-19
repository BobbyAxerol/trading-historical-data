"""Scope-bound durable series stops in the ONE original F4 day ledger.

No GET/admission/refund/unpause/daemon. Registry keys exclude window/cycle/day/
snapshot, so a new checkpoint or UTC day cannot reset a revised series. This
records a STOP, not proof of exchange revision, accepted membership or repair;
caller retains the actual original source/public evidence addressed by SHA.
"""
from dataclasses import dataclass
import hashlib
import re

from collectors.okx.catalog import CATALOG_PATH,strict_json
from collectors.okx.core_history import PATHS
from collectors.okx.liquidity_pilot.liquidity import spread_id
from collectors.okx.venue_bars import require
from collectors.okx.venue_journal import encoded
from tools.okx_overnight import f_finish_f4_meter as dual
from tools.okx_overnight.f_finish_f4_venue import DATASETS,Window
from tools.okx_overnight.n04_budget import DailyLedger,identifier
from tools.okx_overnight.n04_plan import REST_SCOPE,ARCHIVE_SCOPE,group_id

TABLE='f4_series_pauses'
COLUMNS=('key','family','dataset','kind','identity','cycle','evidence_sha256','reason','observed_ms','evidence_json')
REASONS=frozenset(('NATIVE_SOURCE_REVISION','PUBLIC_OVERLAP_REVISION','SOURCE_UNIT_OR_PRECISION'))
MAX_SERIES=4096
DDL='''CREATE TABLE f4_series_pauses(
 key TEXT PRIMARY KEY,family TEXT NOT NULL,dataset TEXT NOT NULL,kind TEXT NOT NULL,
 identity TEXT NOT NULL,cycle TEXT NOT NULL,evidence_sha256 TEXT NOT NULL,
 reason TEXT NOT NULL,observed_ms INTEGER NOT NULL,evidence_json TEXT)'''


@dataclass(frozen=True)
class Series:
    family:str
    dataset:str
    kind:str
    identity:str

    def key(self):
        require(all(type(value) is str and 0<len(value)<=256 for value in
            (self.family,self.dataset,self.kind,self.identity)),'F4_PAUSE_BOUNDED_EXACT_SERIES_DIMENSIONS')
        if self.family=='venue':
            valid=self.dataset==DATASETS.get(self.kind) and re.fullmatch('[A-Z0-9]+(?:-[A-Z0-9]+){1,7}',self.identity)
        elif self.family=='core':
            from tools.okx_overnight.f_finish_f4_native_page import ETH_TRADES
            valid=self.dataset=='okx_core_history_v1' and ((self.kind,self.identity) in REST_SCOPE
                or self.kind=='trades' and self.identity in ETH_TRADES)
        elif self.family=='nonbook':
            valid=self.dataset=='okx_nonbook_history_v1' and self.kind=='archive' and self.identity in {
                group_id(group) for group in ARCHIVE_SCOPE}
        elif self.family=='liquidity':
            valid=(self.dataset=='okx_rfq_public_executions_v1' and self.kind=='packages' and self.identity=='ETH') or (
                self.dataset=='okx_nitro_market_history_v1' and self.kind in {'candles_1m','candles_1Dutc','public_trades'}
                and spread_id(self.identity)==self.identity)
        else:valid=False
        require(bool(valid),'F4_PAUSE_ONLY_DECLARED_FAMILY_AND_SERIES_SYNTAX_NOT_SCOPE_AUTHORITY')
        return hashlib.sha256(encoded(['HMD_F4_SHARED_SERIES_STOP_V1',self.family,self.dataset,self.kind,self.identity])).hexdigest()


def venue_series(window):
    require(type(window) is Window,'F4_PAUSE_EXACT_NATIVE_WINDOW');window.request()
    return Series('venue',DATASETS[window.frontier.kind],window.frontier.kind,window.frontier.instrument.inst_id)


def legacy_request_series(path,params):
    """After ORIGINAL N04 scope validation only; this grants no request."""
    if path in PATHS.values():
        kind=next(k for k,value in PATHS.items() if value==path)
        return Series('core','okx_core_history_v1',kind,params.get('ccy' if kind=='borrow' else 'instId'))
    if path==CATALOG_PATH:
        group=(params.get('module'),params.get('instType'),params.get('instIdList',params.get('instFamilyList')))
        return Series('nonbook','okx_nonbook_history_v1','archive',group_id(group))
    if path=='/api/v5/rfq/public-trades':return Series('liquidity','okx_rfq_public_executions_v1','packages','ETH')
    require(path in {'/api/v5/market/sprd-history-candles','/api/v5/market/sprd-candles','/api/v5/sprd/public-trades'},
        'F4_PAUSE_NO_OTHER_LEGACY_ROUTE')
    if path=='/api/v5/sprd/public-trades':kind='public_trades'
    else:
        require(params.get('bar') in {'1m','1Dutc'},'F4_PAUSE_EXPLICIT_NATIVE_NITRO_INTERVAL')
        kind='candles_'+params['bar']
    return Series('liquidity','okx_nitro_market_history_v1',kind,params.get('sprdId'))


class Registry:
    """Existing new-F4-scope DailyLedger ONLY. No own DB, day or budget.

    First stop/evidence remains immutable. No auto-unpause/row replacement or
    per-worker registry. A hash/key alone never authenticates accepted scope.
    """
    def __init__(self,shared,*,activation,scope):
        require(type(shared) is DailyLedger and shared.binding==dual.binding(activation,scope)
            and shared.policy==dual.policy(scope),'F4_PAUSE_ORIGINAL_SHARED_LEDGER_AND_IMMUTABLE_SCOPE')
        self.shared=shared;self.db=shared.db
        self.expected_binding=shared.binding;self.expected_policy=shared.policy
        with shared.transaction():
            meta=self._meta()
            existing=self.db.execute("SELECT type FROM sqlite_schema WHERE name=?",(TABLE,)).fetchone()
            if existing is None:self.db.execute(DDL)
            else:require(existing['type']=='table','F4_PAUSE_ORIGINAL_TABLE_NOT_VIEW')
            columns=list(self.db.execute('PRAGMA table_info('+TABLE+')'))
            require(tuple(row['name'] for row in columns)==COLUMNS
                and tuple(row['name'] for row in columns if row['pk'])==('key',)
                and not self.db.execute("SELECT 1 FROM sqlite_schema WHERE type='trigger' AND tbl_name=?",(TABLE,)).fetchone()
                and self.db.execute('SELECT count(*) FROM '+TABLE).fetchone()[0]<=MAX_SERIES,
                'F4_PAUSE_EXISTING_SCHEMA_OR_CAP_NO_RESET_OR_MIGRATION')
            # Reopening must not hide a damaged key as "no stop for this
            # series". This bounded <=4096-row pass changes no old evidence.
            for row in self.db.execute('SELECT * FROM '+TABLE):
                self._record(row,Series(*(row[k] for k in ('family','dataset','kind','identity'))),meta['last_ms'])

    def _meta(self,now_ms=None):
        from tools.okx_overnight.f4r_stop import active_reason
        row=self.db.execute('SELECT * FROM meta WHERE id=1').fetchone()
        require(row is not None and row['binding']==self.expected_binding and row['policy']==self.expected_policy
            and not active_reason(self.db,row),'F4_PAUSE_SHARED_BINDING_POLICY_OR_GLOBAL_STOP')
        if now_ms is not None:
            require(type(now_ms) is int and now_ms>=row['last_ms'],'F4_PAUSE_ORIGINAL_CLOCK_NO_ROLLBACK')
        return row

    @staticmethod
    def _record(row,series,now_ms):
        key=series.key()
        require(tuple(row.keys())==COLUMNS and tuple(row[k] for k in ('key','family','dataset','kind','identity'))
                ==(key,series.family,series.dataset,series.kind,series.identity)
            and row['reason'] in REASONS and type(row['observed_ms']) is int and 0<=row['observed_ms']<=now_ms,
            'F4_PAUSE_ORIGINAL_IMMUTABLE_SERIES_STOP_RECORD')
        identifier(row['cycle']);identifier(row['evidence_sha256'])
        evidence=row['evidence_json']
        if evidence is not None:
            require(type(evidence) is str and 0<len(evidence.encode())<=65536
                and encoded(strict_json(evidence))==evidence.encode()
                and hashlib.sha256(evidence.encode()).hexdigest()==row['evidence_sha256'],
                'F4_PAUSE_ORIGINAL_INLINE_EVIDENCE_HASH_AND_CANONICAL_BYTES')
        return dict(row)

    def first(self,series,*,now_ms):
        require(type(series) is Series,'F4_PAUSE_EXACT_SERIES_KEY');key=series.key();self._meta(now_ms)
        row=self.db.execute('SELECT * FROM '+TABLE+' WHERE key=?',(key,)).fetchone()
        return None if row is None else self._record(row,series,now_ms)

    def assert_open(self,series,*,now_ms):
        require(self.first(series,now_ms=now_ms) is None,'F4_PAUSE_SERIES_STOPPED_ACROSS_ALL_CYCLES')

    def pause(self,series,*,cycle,evidence_sha256,reason,observed_ms,now_ms):
        require(type(series) is Series,'F4_PAUSE_EXACT_SERIES_KEY');key=series.key()
        identifier(cycle);identifier(evidence_sha256)
        require(reason in REASONS and type(observed_ms) is int and type(now_ms) is int
            and 0<=observed_ms<=now_ms,'F4_PAUSE_EXACT_REASON_ORIGINAL_EVIDENCE_AND_CLOCK')
        with self.shared.transaction():
            self._meta(now_ms);self.shared.clock(now_ms)
            old=self.first(series,now_ms=now_ms)
            if old is None:
                require(self.db.execute('SELECT count(*) FROM '+TABLE).fetchone()[0]<MAX_SERIES,
                    'F4_PAUSE_REGISTRY_CAP_NO_SILENT_EVICTION')
                self.db.execute('INSERT INTO '+TABLE+' VALUES(?,?,?,?,?,?,?,?,?,?)',
                    (key,series.family,series.dataset,series.kind,series.identity,cycle,evidence_sha256,reason,observed_ms,None))
        first=self.first(series,now_ms=now_ms)
        return dict(status='F4_SHARED_SERIES_STOP_RETAINED_NO_AUTO_UNPAUSE',first=first,
            later_evidence_did_not_replace_first=first['evidence_sha256']!=evidence_sha256,
            provider_requests=0,budget_or_frontier_advanced=False,consumer_released=False)

    def pause_evidence(self,series,*,cycle,evidence,observed_ms,now_ms):
        """ALL group stops + bounded evidence in ONE original FULL-sync commit.

        No filesystem-evidence/DB crash gap and no scan of other cycle roots.
        This new F4 schema is not a migration of an existing service ledger.
        Original first stops remain immutable even when already external-only.
        Caller still proves the original physical/public/source revision.
        """
        require(type(series) is tuple and 1<=len(series)<=4
            and all(type(item) is Series for item in series)
            and len({item.key() for item in series})==len(series),
            'F4_PAUSE_ATOMIC_BOUNDED_DISTINCT_GROUP')
        identifier(cycle)
        require(type(evidence) is bytes and 0<len(evidence)<=65536
            and encoded(strict_json(evidence))==evidence and type(observed_ms) is int
            and type(now_ms) is int and 0<=observed_ms<=now_ms,
            'F4_PAUSE_BOUNDED_CANONICAL_INLINE_EVIDENCE_AND_ORIGINAL_CLOCK')
        digest=hashlib.sha256(evidence).hexdigest();text=evidence.decode()
        with self.shared.transaction():
            self._meta(now_ms);self.shared.clock(now_ms)
            missing=[item for item in series if self.first(item,now_ms=now_ms) is None]
            require(self.db.execute('SELECT count(*) FROM '+TABLE).fetchone()[0]+len(missing)<=MAX_SERIES,
                'F4_PAUSE_REGISTRY_CAP_NO_PARTIAL_GROUP_OR_EVICTION')
            for item in missing:
                self.db.execute('INSERT INTO '+TABLE+' VALUES(?,?,?,?,?,?,?,?,?,?)',
                    (item.key(),item.family,item.dataset,item.kind,item.identity,cycle,digest,
                     'PUBLIC_OVERLAP_REVISION',observed_ms,text))
        return dict(status='F4_SHARED_GROUP_STOP_AND_EVIDENCE_ATOMIC_NO_AUTO_UNPAUSE',
            first=[self.first(item,now_ms=now_ms) for item in series],
            provider_requests=0,budget_or_frontier_advanced=False,consumer_released=False)
