"""Reuse fsynced wire responses before another GET; no updater activation.

N04 owns the original reservation/raw/hash/backoff settlement. This adds only
bounded same-cycle lookup. It never treats a missing response as zero bytes,
chooses a revised response silently, advances a journal cursor or retries.
"""
import hashlib

from collectors.okx.client import SourceError,decode_envelope
from collectors.okx.nonbook_t1 import require
from tools.okx_overnight.n04_wire import JsonWire,MAX_RESPONSE,checked_json,digest


class ReplayWire(JsonWire):
    def retained(self,path,params):
        """Recover/adopt exact original bytes; NONE means no matching attempt.

        Caller still recovers its acquisition journal and compares canonical
        overlap before publication. A known retryable error remains an error:
        a separate GET after shared cooldown still needs BOTH admissions and
        the original two-attempt cap. There is no retry loop here.
        """
        self._validate(path,params);self.guard(0)
        records=self.ledger.db.execute("SELECT id,state,started_ms FROM reservations "
            "WHERE kind='get' AND cycle=? AND item=? ORDER BY started_ms,id LIMIT 3",
            (self.cycle,digest([path,params]))).fetchall()
        require(len(records)<=2,'F4_ORIGINAL_WIRE_ATTEMPT_CAP_NOT_RESET')
        if not records:return None
        chosen=None;last_error=None
        for record in records:
            self.guard(0);token=record['id'];folder=self.root/token
            require(all((folder/name).is_file() for name in ('request.json','received.json','response.bin')),
                'F4_UNKNOWN_WIRE_RESPONSE_RETAINED_NO_NETWORK_RETRY')
            # Independently revalidates original scope/reservation/day/response
            # hashes and fsync receipts. Exact repeat settlement cannot refund.
            self.recover(token)
            request=checked_json(folder/'request.json',64*1024)
            receipt=checked_json(folder/'received.json',16*1024)
            require(request['path']==path and request['params']==params,
                'F4_RETAINED_RESPONSE_EXACT_ORIGINAL_REQUEST_NOT_LATEST_REPIN')
            raw_path=folder/'response.bin'
            require(raw_path.resolve()==raw_path and not raw_path.is_symlink() and raw_path.is_file(),
                'F4_RETAINED_PHYSICAL_RAW_RESPONSE')
            before=raw_path.stat()
            require(before.st_size<=MAX_RESPONSE,'F4_RETAINED_BOUNDED_RAW_RESPONSE')
            raw=raw_path.read_bytes()
            after=raw_path.stat()
            signature=lambda st:(st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns,st.st_ctime_ns)
            require(signature(before)==signature(after) and len(raw)==before.st_size,
                'F4_RETAINED_RESPONSE_CHANGED_DURING_READ')
            require(len(raw)==receipt['bytes'] and hashlib.sha256(raw).hexdigest()==receipt['response_sha256'],
                'F4_RETAINED_RESPONSE_CHANGED_AFTER_SETTLEMENT')
            status=receipt['http_status']
            if status!=200:
                last_error=SourceError('HTTP_'+str(status),retryable=status==429 or status>=500,
                    retry_after=receipt['retry_after_seconds']);continue
            try:rows=decode_envelope(raw)
            except SourceError as exc:last_error=exc;continue
            if chosen is not None:
                require(chosen['raw']==raw,'F4_MULTIPLE_SUCCESSFUL_RESPONSES_DIFFER_SOURCE_REVISION')
                continue  # Preserve first original observation, not a newer copy.
            chosen=dict(rows=rows,raw=raw,receipt=receipt,token=token,
                status='RAW_DURABLE_NOT_COVERAGE_OR_CURSOR_ACCEPTANCE',retained_reused=True,
                replay_network_requests=0,original_observation_preserved=True)
        if chosen is not None:return chosen
        require(last_error is not None,'F4_RETAINED_ATTEMPT_HAS_NO_AUTHENTICATED_OUTCOME')
        raise last_error

    def get_or_replay(self,path,params):
        original=self.retained(path,params)
        return self.get(path,params) if original is None else original
