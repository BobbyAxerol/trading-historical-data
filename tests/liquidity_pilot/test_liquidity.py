"""Small stdlib tests; no network, Arrow, canonical data or runtime state."""
import copy
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import socket
import struct
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/'collectors/okx/liquidity_pilot'))
from liquidity import (Stop, BucketDone, RfqBoundary, Store, Client, encoded, validate_request,
                       decimal_text, rfq_rows, candle_rows, book_rows, rfq_cursor,
                       history_rfq, now_ms, rfq_boundary, rfq_page_rows, commit_rfq_history_page)
from liquidity_ws import PublicWS, Idle
from liquidity_parquet import iter_private

PACKET=json.loads((ROOT/'configs/liquidity_pilot/eth_20261111.packet.json').read_text())


def rfq(block='20', inst='ETH-USDT', group=''):
    return dict(blockTdId=block,groupId=group,cTime='1700000000000',strategy='TEST',inverse=False,
                legs=[dict(instId=inst,side='buy',px='-0.003',sz='2.5',tradeId='100')])


class Normalization(unittest.TestCase):
    def test_only_public_routes_and_eth(self):
        for path, params in [('/api/v5/rfq/create-rfq',{}),
                             ('/api/v5/sprd/trades',{}),
                             ('/api/v5/sprd/spreads',dict(baseCcy='BTC',state='live')),
                             ('/api/v5/market/sprd-history-candles',dict(sprdId='BTC-USDT_BTC-USDT-SWAP',limit='100',bar='1m'))]:
            with self.assertRaises(Stop):
                validate_request(path,params)

    def test_signed_exact_numbers(self):
        self.assertEqual(decimal_text('-0.000000000000000001'),'-0.000000000000000001')
        for value in ('NaN','Infinity','0.0000000000000000001','100000000000000000000'):
            with self.assertRaises(Stop):
                decimal_text(value)
        with self.assertRaises(Stop):
            decimal_text('-1',nonnegative=True)

    def test_rfq_preserves_complete_mixed_package(self):
        item=rfq()
        item['legs'].append(dict(instId='BTC-USD-SWAP',side='sell',px='45000',sz='10',tradeId='200'))
        rows=rfq_rows([item],1700001000000,'abc')
        self.assertEqual(len(rows),3)
        self.assertTrue(rows[0]['mixed_underlying'])
        self.assertEqual(rows[2]['quantity_unit'],'CONTRACTS')
        self.assertEqual(rows[0]['modeled_available_ts_ms'],1700000900000)
        self.assertIsNone(rows[0]['source_published_ts_ms'])
        self.assertEqual(rfq_rows([rfq(inst='BTC-USDT')],1700001000000,'abc'),[])

    def test_group_no_ids_is_not_claimed_venue_unique(self):
        item=rfq(block='',group='group123')
        item['legs'][0]['tradeId']=''
        rows=rfq_rows([item],1700001000000,'abc')
        self.assertIn('NOT_PROVEN_UNIQUE',rows[0]['identity_quality'])
        with self.assertRaises(Stop):
            rfq_cursor([item])

    def test_preserve_native_usdt_option_id(self):
        rows=rfq_rows([rfq(inst='ETH-USD_UM-261225-2000-P')],1700001000000,'abc')
        self.assertEqual(rows[1]['instrument'],'ETH-USD_UM-261225-2000-P')

    def test_all_thirty_verified_source_pages_normalize(self):
        # Optional explicit public fixture binding; no canonical/secret access.
        # Synthetic unit suite remains portable. Actual-source check is a
        # separate run when HMD_LIQUIDITY_FIXTURE_ROOT is deliberately supplied.
        import os
        root=os.environ.get('HMD_LIQUIDITY_FIXTURE_ROOT')
        if root is None:
            self.assertEqual(len(rfq_rows([rfq()],1700001000000,'fixture')),2)
            return
        root=Path(root)
        count=0
        for index in range(63,93):
            doc=json.loads((root/(str(index).zfill(3)+'-body')).read_text())
            rows=rfq_rows(doc['data'],1794385000000,'fixture')
            count+=sum(r['dataset']=='rfq_package' for r in rows)
        self.assertEqual(count,1010)

    def test_cursor_minimum_must_be_strictly_older(self):
        self.assertEqual(rfq_cursor([rfq('19'),rfq('18')],'20'),'18')
        with self.assertRaises(Stop):
            rfq_cursor([rfq('20')],'20')

    def test_overlap_keeps_all_rows_and_explicit_source_witness(self):
        items=[rfq('21'),rfq('20'),rfq('19')]
        rows,boundary=rfq_page_rows(items,1700001000000,'saved','20')
        self.assertEqual(boundary['next_cursor'],'19')
        self.assertEqual((boundary['newer_ids'],boundary['equal_ids']),(1,1))
        packages=[r for r in rows if r['dataset']=='rfq_package']
        self.assertEqual([r['block_id'] for r in packages],['21','20','19'])
        self.assertEqual([r['source_row'] for r in packages],[0,1,2])
        anomaly=rows[-1]
        self.assertEqual(anomaly['dataset'],'rfq_cursor_anomaly')
        self.assertEqual(anomaly['raw_response_sha256'],'saved')
        self.assertTrue(anomaly['all_source_rows_retained'])
        self.assertNotIn('qualification',packages[0])

    def test_nonadvancing_invalid_and_uncursorable_boundaries_stay_blocked(self):
        for items,previous in [([rfq('21'),rfq('20')],'20'),
                               ([rfq('19'),rfq('',group='g')],'20'),
                               ([rfq('bad')],'20'),([rfq('19')],'invalid'),
                               ([rfq('19')]*101,'20')]:
            with self.assertRaises(RfqBoundary):
                rfq_boundary(items,previous)

    def test_confirmed_bars_signed_and_utc(self):
        item=['1699999980000','-2','0','-3','-1','0.001','1']
        rows=candle_rows([item],'ETH-USDT_ETH-USDT-SWAP','1m',1700001000000,'abc')
        self.assertEqual(rows[0]['open'],'-2')
        self.assertEqual(rows[0]['close_ts_ms'],1700000040000)
        self.assertEqual(candle_rows([item[:-1]+['0']],'ETH-USDT_ETH-USDT-SWAP','1m',1700001000000,'abc'),[])
        with self.assertRaises(Stop):
            candle_rows([item,item],'ETH-USDT_ETH-USDT-SWAP','1m',1700001000000,'abc')

    def test_ohlc_cannot_cross_bounds(self):
        item=['1699999980000','-2','-4','-3','-1','0.001','1']
        with self.assertRaises(Stop):
            candle_rows([item],'ETH-USDT_ETH-USDT-SWAP','1m',1700001000000,'abc')

    def test_native_l5_signed_sizes_and_empty_sides(self):
        msg=dict(arg=dict(channel='sprd-books5',sprdId='ETH-USDT_ETH-USDT-SWAP'),
                 data=[dict(ts='1700000000000',bids=[['-2','1.2','1']],asks=[['-1','2','2']],seqId=10)])
        rows=book_rows(msg,1700001000000,'abc','1')
        self.assertEqual(rows[0]['bids'][0][0],'-2')
        self.assertTrue(rows[0]['snapshot'])
        self.assertEqual(rows[0]['depth_limit'],5)
        msg['data'][0]['asks']=[]
        self.assertEqual(book_rows(msg,1700001000000,'abc','1')[0]['asks'],[])

    def test_crossed_or_unsorted_l5_retained_not_silently_fixed(self):
        msg=dict(arg=dict(channel='sprd-books5',sprdId='ETH-USDT_ETH-USDT-SWAP'),
                 data=[dict(ts='1700000000000',bids=[['3','1','1']],asks=[['2','1','1']])])
        with self.assertRaises(Stop):
            book_rows(msg,1700001000000,'abc','1')


class Ledger(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.clock=[1000.]
        self.store=Store(self.tmp.name,PACKET,clock=lambda:self.clock[0])

    def tearDown(self):
        self.store.db.close()
        self.tmp.cleanup()

    def test_rate_limit_shared_across_buckets(self):
        self.assertIsNotNone(self.store.reserve_request('rfq',{}))
        self.assertIsNone(self.store.reserve_request('live',{}))
        self.clock[0]+=1
        self.assertIsNotNone(self.store.reserve_request('live',{}))

    def test_crash_reservation_never_resets(self):
        self.store.reserve_request('rfq',{})
        charged=self.store.get('network_charged')
        self.store.db.close()
        self.store=Store(self.tmp.name,PACKET,clock=lambda:self.clock[0])
        self.assertEqual(self.store.get('network_charged'),charged)
        self.assertEqual(self.store.get('started'),1000)

    def test_success_refunds_only_known_unused_reserved_bytes(self):
        req=self.store.reserve_request('rfq',{})
        sha=self.store.settle_request(req,b'{"code":"0","data":[]}',200)
        self.assertEqual(self.store.get('network_charged'),22)
        self.assertTrue((Path(self.tmp.name)/'raw'/sha).exists())
        with self.assertRaises(Stop):
            self.store.settle_request(req,b'',200)

    def test_zero_bucket_and_global_byte_caps(self):
        self.store.packet=copy.deepcopy(PACKET)
        self.store.packet['request_caps']['rfq']=0
        with self.assertRaises(BucketDone):
            self.store.reserve_request('rfq',{})
        with self.assertRaises(Stop):
            self.store.charge(PACKET['download_bytes']+1)

    def test_packet_identity_cannot_be_changed(self):
        modified=dict(PACKET,download_bytes=99999999)
        with self.assertRaises(Stop):
            Store(self.tmp.name,modified)

    def test_dedup_observation_and_retain_financial_revision(self):
        rows=rfq_rows([rfq()],1700001000000,'abc')
        self.store.commit(rows)
        later=[dict(r,received_ts_ms=1700002000000,ingested_ts_ms=1700002000000,source_sha256='new') for r in rows]
        self.store.commit(later)
        self.assertEqual(self.store.db.execute('SELECT count(*) FROM records').fetchone()[0],2)
        revised=dict(rows[1],price='-0.004')
        self.store.commit([revised])
        self.assertEqual(self.store.db.execute('SELECT count(*) FROM records').fetchone()[0],3)

    def test_empty_success_is_eof_but_business_error_is_not(self):
        class Fake:
            def get(self,*_):
                return dict(code='51001',data=[]),0,'a'
        import threading
        with self.assertRaises(Stop):
            history_rfq(Fake(),self.store,lambda **_:None,threading.Event())
        self.assertIsNone(self.store.get('rfq_history'))
        class Empty:
            def get(self,*_):
                return dict(code='0',data=[]),0,'a'
        history_rfq(Empty(),self.store,lambda **_:None,threading.Event())
        self.assertEqual(self.store.get('rfq_history')['status'],'SOURCE_EOF_OBSERVED')

    def test_overlap_anomaly_and_cursor_are_one_commit_and_eof_retains_warning(self):
        self.store.set('rfq_history',dict(cursor='20',pages=1))
        class Saved:
            def __init__(self): self.pages=iter([[rfq('21'),rfq('19')],[]])
            def get(self,*_): return dict(code='0',data=next(self.pages)),1700001000000,'saved'
        import threading
        history_rfq(Saved(),self.store,lambda **_:None,threading.Event())
        state=self.store.get('rfq_history')
        self.assertEqual(state['cursor'],'19')
        self.assertEqual(state['pages'],2)
        self.assertEqual(state['source_overlap_pages'],1)
        self.assertEqual(state['status'],'SOURCE_EOF_OBSERVED')
        self.assertIn('NOT_CERTIFIED_COMPLETE',state['coverage_quality'])
        self.assertEqual(self.store.db.execute("SELECT count(*) FROM records WHERE dataset='rfq_cursor_anomaly'").fetchone()[0],1)
        self.assertEqual(self.store.get('network_charged'),0)
        self.assertEqual(self.store.get('started'),1000.)

    def test_nonprogress_retains_cursor_and_does_not_invent_eof(self):
        before=dict(cursor='20',pages=1)
        self.store.set('rfq_history',before)
        with self.assertRaises(RfqBoundary):
            commit_rfq_history_page(self.store,[rfq('21'),rfq('20')],1700001000000,'saved')
        self.assertEqual(self.store.get('rfq_history'),before)
        self.assertEqual(self.store.get('rfq_history_blocker')['status'],'SOURCE_CURSOR_BLOCKED_NOT_EOF')
        self.assertEqual(self.store.db.execute('SELECT count(*) FROM records').fetchone()[0],0)

    def test_bad_financial_row_cannot_advance_or_commit_anomaly(self):
        self.store.set('rfq_history',dict(cursor='20',pages=1))
        item=rfq('19');item['legs'][0]['side']='invalid'
        with self.assertRaises(Stop):
            commit_rfq_history_page(self.store,[rfq('21'),item],1700001000000,'saved')
        self.assertEqual(self.store.get('rfq_history')['cursor'],'20')
        self.assertEqual(self.store.db.execute('SELECT count(*) FROM records').fetchone()[0],0)

    def test_retained_actual_r3_page_advances_without_dropping_packages(self):
        root=os.environ.get('HMD_LIQUIDITY_RETAINED_ROOT')
        if root:
            page=Path(root)/'raw/f097808abff5d0d7dc344c70cbcb1288dfa3673df00b95648a59bfa80c83e78b'
            raw=page.read_bytes();sha=hashlib.sha256(raw).hexdigest()
            self.assertEqual(sha,page.name)
            items=json.loads(raw)['data'];previous='567101343236902912'
            expected='566907913227493376';expected_packages=60
        else:
            items=[rfq('21'),rfq('19')];previous='20';expected='19';expected_packages=2;sha='saved'
        self.store.set('rfq_history',dict(cursor=previous,pages=766))
        state=commit_rfq_history_page(self.store,items,1794390181000,sha)
        self.assertEqual(state['cursor'],expected)
        self.assertEqual(state['pages'],767)
        self.assertEqual(state['source_overlap_pages'],1)
        self.assertEqual(self.store.db.execute("SELECT count(*) FROM records WHERE dataset='rfq_package'").fetchone()[0],expected_packages)
        packages=[json.loads(x[0]) for x in self.store.db.execute("SELECT payload FROM records WHERE dataset='rfq_package' ORDER BY id")]
        expected_items=[(i,x) for i,x in enumerate(items) if any(l['instId'].startswith('ETH-') for l in x['legs'])]
        self.assertEqual([(p['source_row'],p['raw_json']) for p in packages],[(i,encoded(x).decode()) for i,x in expected_items])

    def test_bounded_reader_half_open_and_keyset(self):
        rows=rfq_rows([rfq()],1700001000000,'abc')
        self.store.commit(rows)
        args=dict(dataset='rfq_leg',instrument='ETH-USDT',start_ms=1700000000000,end_ms=1700000000001,max_rows=1)
        chunks=list(iter_private(self.store,**args))
        self.assertEqual(len(chunks),1)
        self.assertEqual(list(iter_private(self.store,**args,after_id=chunks[0]['after_id'])),[])
        args['end_ms']=1700000000000
        with self.assertRaises(ValueError):
            list(iter_private(self.store,**args))


class RecoveryGuards(unittest.TestCase):
    def setUp(self):
        spec=importlib.util.spec_from_file_location('liquidity_launcher',ROOT/'tools/run_okx_liquidity_20261111.py')
        self.launcher=importlib.util.module_from_spec(spec);spec.loader.exec_module(self.launcher)
        m=self.launcher
        state=dict(Status='exited',ExitCode=1,OOMKilled=False,Running=False,Paused=False,Restarting=False)
        host=dict(NanoCpus=1000000000,Memory=1073741824,MemorySwap=1073741824,PidsLimit=128,
                  ReadonlyRootfs=True,CapDrop=['ALL'],SecurityOpt=['no-new-privileges'],RestartPolicy=dict(Name='no'))
        mounts=[dict(Destination=k,Source=str(v),RW=rw,Type='bind') for k,v,rw in [
            ('/output',m.OUTPUT,True),('/log',m.LOGS,True),('/probe',m.PROBE,False),
            ('/monitor',m.RUNTIME/'state/monitoring',False),
            ('/volume-identity.json','/mnt/primus_market_data_01/primus/historical-market-data/.volume-identity.json',False)]]
        inspected=dict(Id=m.R3_ID,Image=m.IMAGE,State=state,HostConfig=host,
                       Config=dict(User='1000:1000',Entrypoint=['python']),Mounts=mounts)
        history=dict(cursor='567101343236902912',pages=766)
        result=dict(status='STOPPED_RETAINED',
                    errors=['rfq_history: Stop: provider RFQ older cursor not exclusive/advancing'],
                    remaining_unmaterialized=82541,requests=dict(rfq=739,candles=617,live=59),rfq_history=history)
        meta=dict(started=1794388074.7068925,network_charged=29146869,ws_connections=2,
                  probe_adopted=True,rfq_history=copy.deepcopy(history))
        self.args=[inspected,dict(packet=PACKET),dict(container_id=m.R3_ID),result,meta,
                   dict(requests=1415,records=180650,parts=86),PACKET,1794391200.]

    def test_only_exact_settled_r3_is_accepted(self):
        self.assertIsNone(self.launcher.validate_r4_metadata(*self.args))

    def test_live_or_oom_container_never_recovered(self):
        for field,value in [('Running',True),('OOMKilled',True),('ExitCode',137)]:
            args=copy.deepcopy(self.args);args[0]['State'][field]=value
            with self.assertRaises(SystemExit):self.launcher.validate_r4_metadata(*args)

    def test_resources_mounts_and_identity_cannot_drift(self):
        for kind in ('cpu','ram','mount','identity'):
            args=copy.deepcopy(self.args)
            if kind=='cpu':args[0]['HostConfig']['NanoCpus']=2000000000
            if kind=='ram':args[0]['HostConfig']['Memory']=2*1073741824
            if kind=='mount':args[0]['Mounts'][0]['RW']=False
            if kind=='identity':args[0]['Id']='different'
            with self.assertRaises(SystemExit):self.launcher.validate_r4_metadata(*args)

    def test_spent_accounting_and_pending_rows_cannot_reset(self):
        for kind in ('charged','started','requests','pending'):
            args=copy.deepcopy(self.args)
            if kind=='charged':args[4]['network_charged']=0
            if kind=='started':args[4]['started']=args[-1]
            if kind=='requests':args[5]['requests']=0
            if kind=='pending':args[3]['remaining_unmaterialized']=0
            with self.assertRaises(SystemExit):self.launcher.validate_r4_metadata(*args)

    def test_expired_original_history_deadline_is_not_extended(self):
        self.args[-1]=self.args[4]['started']+PACKET['history_seconds']
        with self.assertRaises(SystemExit):self.launcher.validate_r4_metadata(*self.args)

    def test_different_failure_is_not_auto_retry_permission(self):
        self.args[3]['errors']=['different failure']
        with self.assertRaises(SystemExit):self.launcher.validate_r4_metadata(*self.args)


class Frames(unittest.TestCase):
    def setUp(self):
        self.a,self.b=socket.socketpair()
        self.a.settimeout(.1)
        self.ws=PublicWS(lambda _:None,sock=self.a)

    def tearDown(self):
        self.a.close()
        self.b.close()

    def test_fragmented_text_and_ping(self):
        self.b.sendall(b'\x01\x02he\x89\x01x\x80\x03llo')
        self.assertEqual(self.ws.receive(),'hello')
        pong=self.b.recv(100)
        self.assertEqual(pong[0],0x8a)
        self.assertTrue(pong[1]&128)

    def test_client_masks_subscription(self):
        self.ws.send('abc')
        raw=self.b.recv(100)
        self.assertEqual(raw[1],0x83)
        self.assertEqual(bytes(v^raw[2+i%4] for i,v in enumerate(raw[6:])),b'abc')

    def test_frame_and_control_caps(self):
        self.b.sendall(b'\x81\x7f'+struct.pack('!Q',1048577))
        with self.assertRaises(Stop):
            self.ws.receive()

    def test_unexpected_compression_rejected(self):
        self.b.sendall(b'\xc1\x00')
        with self.assertRaises(Stop):
            self.ws.receive()

    def test_orphan_continuation_rejected(self):
        self.b.sendall(b'\x80\x00')
        with self.assertRaises(Stop):
            self.ws.receive()

    def test_idle_and_close_not_silent_data(self):
        with self.assertRaises(Idle):
            self.ws.receive()
        self.b.sendall(b'\x88\x00')
        with self.assertRaises(ConnectionError):
            self.ws.receive()


if __name__=='__main__':
    unittest.main()
