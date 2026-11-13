"""Read-only scope/planning for the new OKX compatibility venue.

No GET, cursor, mutation, old-packet quota or release. Current membership and
requested floors are labelled, never represented as historical availability.
"""
from dataclasses import asdict
import math

from .venue_bars import DAY,crypto_registry_scope,require

CORE_BASES=('BTC','ETH','SOL','BNB','DOGE')
UNIVERSES={
    'core5_usdt_swap':dict(market='SWAP',bases=CORE_BASES),
    'all_crypto_usdt_swap':dict(market='SWAP',observed_current=True),
    'all_crypto_usdt_spot':dict(market='SPOT',observed_current=True),
    'top25_usdt_swap_previous_close':dict(market='SWAP',top_n=25,lag_closed_days=1),
    'top100_usdt_swap_previous_close':dict(market='SWAP',top_n=100,lag_closed_days=1),
    'top400_usdt_swap_previous_close':dict(market='SWAP',top_n=400,lag_closed_days=1),
}


def inventory(registries,*,floor_ms,end_ms):
    require(set(registries)=={'SPOT','SWAP','FUTURES'} and type(floor_ms) is int
        and type(end_ms) is int and 0<floor_ms<end_ms and floor_ms%DAY==end_ms%DAY==0,
        'OKX_EXPLICIT_VENUE_PLAN_INTERVAL')
    scopes={kind:crypto_registry_scope(rows,inst_type=kind) for kind,rows in registries.items()}
    daily=[item for kind in ('SPOT','SWAP','FUTURES') for item in scopes[kind]['instruments']]
    names={kind:{r['instId'] for r in rows if r.get('instCategory')=='1' and r.get('state')=='live'}
        for kind,rows in registries.items()}
    minutes=[base+'-USDT-SWAP' for base in CORE_BASES if base+'-USDT-SWAP' in names['SWAP']]
    requested=[base+'-USDT-SWAP' for base in CORE_BASES]
    extras=['BTC-USDT','ETH-USDT','BETH-ETH','BTC-USD-SWAP','ETH-USD-SWAP']
    minutes.extend(identity for identity in extras if identity in names['SPOT']|names['SWAP'])
    minutes.extend(item.inst_id for item in scopes['FUTURES']['instruments'])
    # Ceiling for this fixed requested period if every symbol existed throughout.
    # It intentionally is NOT an estimate of venue history or an execution grant.
    days=(end_ms-floor_ms)//DAY
    return dict(status='READ_ONLY_CURRENT_SCOPE_NOT_BACKFILL_AUTHORITY',
        current_daily_counts={k:len(v['instruments']) for k,v in scopes.items()},
        daily_instruments=[asdict(item) for item in daily],minute_instruments=minutes,
        unavailable_binance_core_ids=[x for x in requested if x not in names['SWAP']],
        excluded_counts={k:len(v['excluded']) for k,v in scopes.items()},universes=UNIVERSES,
        window=dict(requested_floor_ms=floor_ms,closed_end_exclusive_ms=end_ms),
        naive_daily_rest_ceiling_requests=len(daily)*math.ceil(days/300),
        naive_minute_rest_ceiling_requests=len(minutes)*math.ceil(days*1440/300),
        ceiling_basis='ALL_CURRENT_IDS_EXIST_ENTIRE_REQUESTED_PERIOD_NOT_FORECAST_OR_SOURCE_PROOF',
        historical_universe_proof_verified=False,full_history_verified=False,
        old_quotas_reused=False,runtime_writes=0,consumer_released=False)
