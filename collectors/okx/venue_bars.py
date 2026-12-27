"""Additive OKX/Binance-shaped bar contract, pure source helpers only.

No transport, registry fallback, storage writes or publication. Native contract
volumes are retained; compatibility volume is BASE volume supplied by OKX,
never a current ctVal conversion or contracts silently labelled as coins.
"""
from dataclasses import dataclass
import datetime as dt
from decimal import Decimal
import re

from .catalog import QualificationError, epoch_ms, exact_decimal

MINUTE=60000
DAY=86400000
FEATURES=('open','high','low','close','volume','quote_volume')
METRIC_ROUTES={
    'open_interest':'/api/v5/rubik/stat/contracts/open-interest-history',
    'account_long_short':'/api/v5/rubik/stat/contracts/long-short-account-ratio-contract',
    'top_account_long_short':'/api/v5/rubik/stat/contracts/long-short-account-ratio-contract-top-trader',
    'top_position_long_short':'/api/v5/rubik/stat/contracts/long-short-position-ratio-contract-top-trader',
    'taker_volume':'/api/v5/rubik/stat/taker-volume',
}
RATIO_FIELDS={
    'account_long_short':'count_long_short_ratio',
    'top_account_long_short':'count_toptrader_long_short_ratio',
    'top_position_long_short':'sum_toptrader_long_short_ratio',
}


def require(value,message):
    if not value:raise QualificationError(message)


@dataclass(frozen=True)
class Instrument:
    inst_id:str
    inst_type:str
    base:str
    quote:str
    expiry_ms:int|None=None
    listed_ms:int|None=None

    def validate(self):
        require(self.inst_type in {'SPOT','SWAP','FUTURES'} and
            re.fullmatch('[A-Z0-9]+',self.base) and re.fullmatch('[A-Z0-9]+',self.quote),
            'OKX_EXPLICIT_CRYPTO_INSTRUMENT')
        prefix=f'{self.base}-{self.quote}'
        expected=prefix if self.inst_type=='SPOT' else prefix+'-SWAP' if self.inst_type=='SWAP' else None
        require(self.inst_id==expected if expected else bool(re.fullmatch(re.escape(prefix)+r'-[0-9]{6}',self.inst_id)),
            'OKX_NATIVE_ID_PRODUCT_MISMATCH')
        if self.inst_type=='FUTURES':
            try:dt.datetime.strptime(self.inst_id.rsplit('-',1)[1],'%y%m%d')
            except ValueError:raise QualificationError('OKX_INVALID_DELIVERY_ID') from None
            require(type(self.expiry_ms) is int and self.expiry_ms>0,'OKX_EXPLICIT_EXPIRY_REQUIRED')
        else:require(self.expiry_ms is None,'OKX_NON_DELIVERY_HAS_NO_EXPIRY')
        require(self.listed_ms is None or type(self.listed_ms) is int and self.listed_ms>=0,'OKX_LISTING_TIME')
        return self


def normalize_candle(values,instrument,*,interval,observed_ms,source_sha256):
    """Closed native 9-field OHLCV -> exact values and explicit unit sidecars."""
    instrument.validate()
    require(interval in {'1m','1Dutc'} and type(observed_ms) is int and observed_ms>0
        and isinstance(source_sha256,str) and re.fullmatch('[a-f0-9]{64}',source_sha256), 'OKX_BAR_CONTEXT')
    require(isinstance(values,list) and len(values)==9 and all(isinstance(v,str) for v in values),
        'OKX_NATIVE_NINE_FIELD_CANDLE')
    require(values[-1] in {'0','1'},'OKX_CONFIRM_ENUM')
    if values[-1]=='0':return None
    stamp=epoch_ms(values[0]);duration=MINUTE if interval=='1m' else DAY
    require(stamp%duration==0 and stamp+duration<=observed_ms,'OKX_ONLY_CLOSED_UTC_BARS')
    o,h,l,c=[exact_decimal(v,positive=True) for v in values[1:5]]
    require(l<=min(o,c)<=max(o,c)<=h,'OKX_INVALID_OHLC')
    native,ccy,quote=[exact_decimal(v) for v in values[5:8]]
    require(min(native,ccy,quote)>=0,'OKX_NEGATIVE_VOLUME')
    if instrument.listed_ms is not None:
        require(stamp+duration>instrument.listed_ms,'OKX_PRE_LISTING_ROW')
    if instrument.expiry_ms is not None:
        require(stamp<instrument.expiry_ms,'OKX_POST_EXPIRY_ROW')
    base=native if instrument.inst_type=='SPOT' else ccy
    return dict(time=stamp,symbol=instrument.inst_id,open=o,high=h,low=l,close=c,
        volume=base,quote_volume=quote,venue='OKX',market=instrument.inst_type,
        contract_type='PERPETUAL' if instrument.inst_type=='SWAP' else
            'DELIVERY' if instrument.inst_type=='FUTURES' else 'SPOT',
        interval=interval,volume_native=native,volume_native_unit=instrument.base if instrument.inst_type=='SPOT' else 'CONTRACTS',
        volume_unit=instrument.base,volume_ccy=ccy,quote_currency=instrument.quote,
        quote_volume_unit=instrument.quote,expiry_ms=instrument.expiry_ms,source='okx_history_candles',
        source_sha256=source_sha256,ingested_at=observed_ms,known_from_ms=stamp+duration,
        number_of_trades=None,taker_buy_base_volume=None,taker_buy_quote_volume=None,
        quality_flags=['NATIVE_OKX_VOLUMES','UNSUPPORTED_BINANCE_FIELDS_ARE_NULL',
            'CLOSE_TIME_AVAILABILITY_MODEL_NOT_OBSERVED_PUBLICATION'])


def metric_context(instrument,*,stamp,observed_ms,source_sha256):
    instrument.validate()
    require(instrument.inst_type in {'SWAP','FUTURES'} and type(observed_ms) is int
        and stamp<=observed_ms and isinstance(source_sha256,str)
        and re.fullmatch('[a-f0-9]{64}',source_sha256),'OKX_METRIC_SOURCE_TIME_CONTEXT')
    return dict(source_sha256=source_sha256,ingested_at=observed_ms,known_from_ms=stamp,
        known_time_basis='HISTORICAL_EVENT_TIME_ASSUMPTION_NOT_OBSERVED_PUBLICATION')


def normalize_open_interest(values,instrument,*,period,observed_ms,source_sha256):
    """Never alias contracts as Binance base-coin sum_open_interest."""
    instrument.validate()
    require(instrument.inst_type in {'SWAP','FUTURES'} and period in {'5m','1H','1Dutc'},'OKX_OI_SCOPE_PERIOD')
    require(isinstance(values,list) and len(values)==4 and all(isinstance(v,str) for v in values),'OKX_OI_SCHEMA')
    stamp=epoch_ms(values[0]);native,base,usd=[exact_decimal(v) for v in values[1:]]
    duration={'5m':300000,'1H':3600000,'1Dutc':DAY}[period]
    require(stamp%duration==0,'OKX_OI_PERIOD_ALIGNMENT')
    context=metric_context(instrument,stamp=stamp,observed_ms=observed_ms,source_sha256=source_sha256)
    require(min(native,base,usd)>=0,'OKX_OI_NEGATIVE')
    return dict(time=stamp,symbol=instrument.inst_id,venue='OKX',market=instrument.inst_type,interval=period,
        sum_open_interest=base,sum_open_interest_value=usd,open_interest_contracts=native,
        open_interest_unit=instrument.base,open_interest_value_unit='USD',
        count_toptrader_long_short_ratio=None,sum_toptrader_long_short_ratio=None,
        count_long_short_ratio=None,sum_taker_long_short_vol_ratio=None,
        source='okx_open_interest_history',**context,
        metric_definition='OKX_OI_CCY_AND_USD_NOT_BINANCE_CONTRACT_EQUIVALENCE',
        quality_flags=['VENUE_SPECIFIC_METRIC_POPULATION','RATIOS_REQUIRE_SEPARATE_SOURCE'])


def normalize_ratio(values,instrument,*,kind,period,observed_ms,source_sha256):
    require(kind in RATIO_FIELDS and period=='5m' and isinstance(values,list)
        and len(values)==2 and all(isinstance(v,str) for v in values),'OKX_PER_CONTRACT_RATIO_SOURCE')
    stamp=epoch_ms(values[0]);require(stamp%300000==0,'OKX_RATIO_PERIOD_ALIGNMENT')
    context=metric_context(instrument,stamp=stamp,observed_ms=observed_ms,source_sha256=source_sha256)
    value=exact_decimal(values[1]);require(value>=0,'OKX_NEGATIVE_RATIO')
    return dict(time=stamp,symbol=instrument.inst_id,venue='OKX',market=instrument.inst_type,
        interval=period,metric=RATIO_FIELDS[kind],value=value,source=METRIC_ROUTES[kind],**context,
        metric_definition='OKX_NATIVE_'+kind.upper()+'_NOT_BINANCE_POPULATION_EQUIVALENCE',
        quality_flags=['VENUE_SPECIFIC_METRIC_POPULATION'])


def crypto_registry_scope(records,*,inst_type):
    """Current eligible IDs only, never a backdated listing/delisting universe.

    OKX also lists equities, commodities and new USD_UM/XPERP products in the
    same endpoints. Do not mistake every instrument for conventional crypto
    perpetual/delivery. Unknown crypto products stay explicitly out of scope.
    """
    require(inst_type in {'SPOT','SWAP','FUTURES'} and isinstance(records,list)
        and len(records)<=5000,'OKX_BOUNDED_CURRENT_REGISTRY')
    selected=[];excluded=[];seen=set()
    for row in records:
        require(isinstance(row,dict) and isinstance(row.get('instId'),str)
            and row['instId'] not in seen and row.get('instType')==inst_type,'OKX_REGISTRY_IDENTITY')
        seen.add(row['instId'])
        if row.get('instCategory')!='1':
            excluded.append(dict(symbol=row['instId'],reason='NOT_PROVEN_CRYPTO_CATEGORY_1'));continue
        if row.get('state')!='live':
            excluded.append(dict(symbol=row['instId'],reason='NOT_LIVE_CURRENT_REGISTRY'));continue
        family=row['instId'] if inst_type=='SPOT' else row.get('instFamily','')
        pieces=family.split('-')
        if len(pieces)!=2 or not all(re.fullmatch('[A-Z0-9]+',v) for v in pieces):
            excluded.append(dict(symbol=row['instId'],reason='OTHER_PRODUCT_NEEDS_OWN_PROFILE'));continue
        base,quote=pieces
        wanted=quote=='USDT' if inst_type in {'SPOT','SWAP'} else base in {'BTC','ETH'} and quote=='USD'
        if not wanted:
            excluded.append(dict(symbol=row['instId'],reason='OUTSIDE_INITIAL_QUOTE_OR_DELIVERY_FAMILY'));continue
        listed=epoch_ms(row['listTime']) if row.get('listTime') else None
        expiry=epoch_ms(row['expTime']) if inst_type=='FUTURES' else None
        instrument=Instrument(row['instId'],inst_type,base,quote,expiry,listed).validate()
        selected.append(instrument)
    return dict(instruments=selected,excluded=excluded,current_registry_only=True,
        historical_universe_proof_verified=False,
        basis='OBSERVED_CURRENT_CRYPTO_IDS_NOT_SURVIVORSHIP_FREE_HISTORICAL_MEMBERSHIP')


def rank_daily_universe(rows,*,decision_ms,top_n,market='SWAP'):
    """Only previous fully closed UTC-day bars; never current 24h ticker ranks.

    Result labels the supplied membership basis, not a proof of the historical
    complete listing/delisting universe. Publication must supply that proof.
    """
    require(type(decision_ms) is int and decision_ms%DAY==0 and type(top_n) is int
        and 0<top_n<=1000 and market in {'SPOT','SWAP','FUTURES'},'OKX_UNIVERSE_CONTEXT')
    selected=[];seen=set()
    for row in rows:
        require(row['venue']=='OKX' and row['interval']=='1Dutc' and row['time']==decision_ms-DAY
            and row['known_from_ms']<=decision_ms,'OKX_UNIVERSE_NO_LOOKAHEAD')
        require(row['symbol'] not in seen,'OKX_UNIVERSE_DUPLICATE_SYMBOL');seen.add(row['symbol'])
        if row['market']==market and row['quote_currency']=='USDT':
            require(isinstance(row['quote_volume'],Decimal),'OKX_EXACT_RANK_VOLUME')
            if row['expiry_ms'] is None or row['expiry_ms']>decision_ms:
                selected.append(row)
    selected.sort(key=lambda row:(-row['quote_volume'],row['symbol']))
    return dict(effective_from_ms=decision_ms,ranking_source_day_ms=decision_ms-DAY,
        symbols=[r['symbol'] for r in selected[:top_n]],rank_by='CLOSED_PREVIOUS_UTC_DAY_QUOTE_VOLUME',
        historical_universe_proof_verified=False,source_membership_basis='CALLER_SUPPLIED_NOT_CURRENT_REGISTRY_BACKDATED')
