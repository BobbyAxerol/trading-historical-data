"""Exclusive measured stage costs; no runtime, admission or native imports.

Nested Arrow-stream pulls belong to sort/materialization, not simultaneously
to Parquet writing. Timers are real observations, never a CPU-cap divisor.
Caller still authenticates inputs/denominators and owns global resource caps.
"""
from contextlib import contextmanager
import time

from collectors.okx.nonbook_t1 import require
from tools.okx_overnight.a1_meter import process_io


class StageProfile:
    def __init__(self, *, clock=time.monotonic, cpu=time.process_time,
                 reads=lambda: process_io()['rchar']):
        self.clock,self.cpu,self.reads=clock,cpu,reads
        self.values={};self.stack=[]

    def sample(self):return self.clock(),self.cpu(),self.reads()

    @contextmanager
    def stage(self,name):
        require(type(name) is str and name and len(name)<=64,'A1_STAGE_NAME')
        frame=[name,self.sample(),[0.0,0.0,0]];self.stack.append(frame)
        try:yield
        finally:
            ended=self.sample()
            require(self.stack and self.stack[-1] is frame,'A1_STAGE_STACK')
            self.stack.pop()
            elapsed=[a-b for a,b in zip(ended,frame[1])]
            require(all(n>=0 for n in elapsed),'A1_STAGE_MONOTONIC_COUNTERS')
            exclusive=[a-b for a,b in zip(elapsed,frame[2])]
            # Nested floating subtraction can differ by a few ulps; never
            # accept a materially negative observation or conceal read drift.
            require(exclusive[0]>=-1e-9 and exclusive[1]>=-1e-9 and exclusive[2]>=0,
                'A1_STAGE_EXCLUSIVE_COUNTERS')
            own=self.values.setdefault(name,dict(wall_seconds=0.0,cpu_seconds=0.0,rchar_bytes=0,calls=0))
            for key,value in zip(('wall_seconds','cpu_seconds','rchar_bytes'),exclusive):
                own[key]+=max(0,value)
            own['calls']+=1
            if self.stack:
                parent=self.stack[-1][2]
                for number,value in enumerate(elapsed):parent[number]+=value

    def report(self):
        require(not self.stack,'A1_STAGE_REPORT_ONLY_QUIESCENT')
        return {key:dict(value) for key,value in self.values.items()}


class _TimedReader:
    def __init__(self,reader,profile):self.reader,self.profile=reader,profile
    def __iter__(self):return self
    def __next__(self):
        with self.profile.stage('reconciliation_sort'):return next(self.reader)
    def close(self):
        with self.profile.stage('reconciliation_sort'):self.reader.close()


class TimedStream:
    """Bounded native pulls, including deferred DuckDB work, measured once."""
    def __init__(self,stream,profile):self.stream,self.profile=stream,profile
    def to_arrow_reader(self,*,batch_size):
        with self.profile.stage('reconciliation_sort'):
            reader=self.stream.to_arrow_reader(batch_size=batch_size)
        return _TimedReader(reader,self.profile)
