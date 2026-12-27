"""Read-only actual-sized H09 projection. No fetch, prune or runtime writes."""
from collections import defaultdict
import datetime as dt
import json
from pathlib import Path
import os

RUNTIME=Path('/srv/primus/historical-market-data')
STATE=RUNTIME/'state/okx_historical'
PRODUCTS={'BETH-ETH','ETH-USDT','ETH-USD-SWAP','ETH-USDT-SWAP',
          'ETH-USD-futureschain','ETH-USD-optionchain'}


def measure():
    raw=json.loads((STATE/'phase_h09_raw30/20261005-20261103/inventory.json').read_text())['files']
    core=STATE/'phase_h03_core30/20261005-20261103'
    result=json.loads((core/'result.json').read_text())
    plan=json.loads((STATE/'phase_h10_derivative_release/20261111T123357Z/plan.json').read_text())
    derivative=STATE/'phase_h07_derivatives30/20261005-20261103-v1'
    data=defaultdict(lambda:dict(raw={},parquet={}))
    inodes=set()
    for item in raw:
        assert item['product'] in PRODUCTS and item['status']=='CAPTURED'
        path=Path(item['raw_path']);s=path.stat()
        assert s.st_size==item['raw_bytes'] and not path.is_symlink()
        assert (s.st_dev,s.st_ino) not in inodes
        inodes.add((s.st_dev,s.st_ino))
        data[item['product']]['raw'][item['day']]=s.st_size
    for item in result['results']:
        receipt=json.loads(Path(item['result']).read_text())
        path=Path(receipt['part']['path']);s=path.stat()
        assert s.st_size==item['part_bytes']==receipt['part']['bytes']
        assert (s.st_dev,s.st_ino) not in inodes
        inodes.add((s.st_dev,s.st_ino))
        data[item['product']]['parquet'][item['day']]=s.st_size
    for item in plan['part_links']:
        key=Path(item['source_relative']).parts[1];product,day=key[:-11],key[-10:]
        path=derivative/item['source_relative'];s=path.stat()
        assert product in PRODUCTS and s.st_size==item['bytes']
        assert (s.st_dev,s.st_ino) not in inodes
        inodes.add((s.st_dev,s.st_ino))
        data[product]['parquet'][day]=s.st_size
    assert set(data)==PRODUCTS
    rows=[]
    for product,kind in sorted(data.items()):
        assert len(kind['raw'])==len(kind['parquet'])==30 and kind['raw'].keys()==kind['parquet'].keys()
        rows.append(dict(product=product,days=30,raw_bytes=sum(kind['raw'].values()),
            parquet_bytes=sum(kind['parquet'].values()),
            max_raw_plus_parquet_day_bytes=max(kind['raw'][d]+kind['parquet'][d] for d in kind['raw'])))
    total_raw=sum(r['raw_bytes'] for r in rows);total_parquet=sum(r['parquet_bytes'] for r in rows)
    end=dt.datetime.now(dt.timezone.utc).date()-dt.timedelta(days=1)
    missing_days=(end-dt.date(2025,1,1)).days+1-30
    vol=os.statvfs(RUNTIME/'storage');free=vol.f_bavail*vol.f_frsize
    reserve=305*1024**3;usable=max(0,free-reserve)
    per_day=(total_raw+total_parquet)/30
    return dict(status='ACTUAL_STAT_SIX_GROUP_CAPACITY_NOT_FETCH_AUTHORITY',
        at_utc=dt.datetime.now(dt.timezone.utc).isoformat(),groups=rows,
        raw30_bytes=total_raw,parquet30_bytes=total_parquet,
        parquet_to_compressed_raw_ratio=total_parquet/total_raw,
        volume_available_bytes=free,reserved_bytes=reserve,usable_bytes=usable,
        remaining_days_2025_to_yesterday=missing_days,
        projected_remaining_keep_raw_bytes=round(missing_days*per_day),
        projected_remaining_parquet_only_bytes=round(missing_days*total_parquet/30),
        capacity_days_keep_raw_at_mean=int(usable/per_day),
        conservative_30day_batch_2x_mean_bytes=2*(total_raw+total_parquet),
        scope='ALL_SIX_FULL_CHAIN_ETH_NATIVE_BOOK_GROUPS',
        inference='30day empirical mean NOT a guarantee; growth/composition vary',
        raw_prune_assumed=False,before2025_or_btc=False,new_requests=0,runtime_writes=0)


if __name__=='__main__':print(json.dumps(measure(),sort_keys=True,indent=2))
