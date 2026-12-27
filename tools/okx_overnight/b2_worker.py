"""B2 full184 pilot BEFORE checkpoint, then same-worker conditional64."""
from collectors.okx.history_ingest import encoded,exclusive_file
from collectors.okx.nonbook_precision_resume import _order
from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import sha
from tools.okx_overnight import b2_authority as b
from tools.okx_overnight.b1_worker import main as run_worker
from tools.okx_overnight.n01_batch import RAW184_SHA


class Pilot:
    def __init__(self,*,metrics,plan,amended,run):
        self.metrics,self.plan,self.amended,self.run=metrics,plan,amended,run
        self.before=None;self.active=False

    def begin(self):
        require(self.before is None,'B2_ONE_FULL184_PILOT')
        self.before=self.metrics(fresh=True);self.active=True

    def check(self):
        if self.active: b.pilot_fence(self.before,self.metrics())

    def finish(self,report,item,output,ledger):
        after=self.metrics(fresh=True);b.pilot_fence(self.before,after)
        require(item['logical_file_key']==_order(self.plan)[183]
            and report['raw_sha256']==RAW184_SHA and report['raw_bytes']==50190210
            and report['expanded_bytes']==528771268 and report['source_rows']>0
            and report['selected_rows']>0 and report['all_source_rows_validated'] is True
            and report['members'] and all(m['crc_eof_checked'] for m in report['members'])
            and report['ledger_commit_mode']=='archive_eof' and report['ledger_cache_kib']==524288
            and report['ledger_eof_commits']==1 and report['durable_part_commits']==0
            and 32*1024**2<report['private_ledger_bytes']<=b.GIB
            and report['conflicting_revision_rows']==0,'B2_FULL184_PROOF_REQUIRED')
        require(after['rchar']-self.before['rchar']<=8*report['expanded_bytes']+256*1024**2,
            'B2_PILOT_IO_AMPLIFICATION')
        fit=b.fit_remaining(self.plan,_order(self.plan),report,self.before,after,ledger.summary(),self.amended)
        evidence=dict(status='B2_FULL184_PILOT_AND_FIT_PASS_BEFORE_CHECKPOINT',before=self.before,after=after,
            process_rchar_delta=after['rchar']-self.before['rchar'],fit=fit,
            candidate_sha256=sha(output/'candidate.json'),raw_sha256=RAW184_SHA,
            source_proof_basis='PINNED_EIGHT_GROUP_NATIVE_QUALIFICATION_PLUS_FULL184_CRC_HEADER_UNITS_HASH',
            qualification_sha256=b.T1_PINS['recovery-r2-qualification.json'],
            fresh_rest_proof=False,whole_period_a1=False,raw_deleted=0,consumer_released=False)
        exclusive_file(self.run/'n01-b2-pilot.json',encoded(evidence))
        print(encoded(evidence).decode(),flush=True)
        self.active=False


def main():
    run_worker(authority=b,generation='n01-b2',pilot_factory=Pilot)


if __name__=='__main__':main()
