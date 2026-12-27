"""Small exact rolling RAM witness; no IO, waiting, slot or native imports."""
import math
from tools.okx_overnight.f_finish_budget import require

def sample(previous,*,epoch,available_bytes,floor_bytes):
    require(type(epoch) in (int,float) and math.isfinite(epoch) and type(available_bytes) is int
        and type(floor_bytes) is int and available_bytes>=0 and floor_bytes>0,'F4_RAM_SAMPLE_TYPES')
    if available_bytes<floor_bytes:return []
    if previous and epoch-previous[-1]['epoch']>60:previous=[]
    if previous:
        require(epoch>=previous[-1]['epoch'],'F4_RAM_MONOTONIC_OBSERVATIONS')
        if epoch-previous[-1]['epoch']<15:return list(previous)
    return (list(previous)+[dict(epoch=epoch,bytes=available_bytes)])[-3:]

def ready(samples,*,now,floor_bytes):
    return len(samples)==3 and all(v['bytes']>=floor_bytes for v in samples) and \
        all(samples[i+1]['epoch']-samples[i]['epoch']>=15 for i in range(2)) and \
        all(0<=now-v['epoch']<=60 for v in samples)
