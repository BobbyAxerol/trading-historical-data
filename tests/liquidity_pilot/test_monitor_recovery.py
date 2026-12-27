import unittest
from tools.liquidity_pilot.resume_monitor_20261111 import validate


class MonitorRecoveryTests(unittest.TestCase):
    def args(self):
        return [dict(Status='exited',ExitCode=1,OOMKilled=False,Running=False,Restarting=False,Paused=False),
            dict(status='STOPPED_RETAINED',errors=['candle_history: Stop: fresh passing Discord monitor required',
                'live_rest: Stop: fresh passing Discord monitor required'],remaining_unmaterialized=4519,
                requests=dict(rfq=851,candles=12558,live=524)),
            dict(started=1794388074.7068925,network_charged=112907896,ws_connections=5,probe_adopted=True),
            dict(requests=13933,records=1407540,parts=5470),dict(history_seconds=28800),1794388075]

    def test_exact_failure_accepts(self):validate(*self.args())

    def test_changed_scope_accounting_or_deadline_refuses(self):
        for index,key,value in [(0,'OOMKilled',True),(0,'Running',True),(1,'remaining_unmaterialized',0),
                (2,'started',1794388075),(2,'network_charged',0),(3,'parts',0)]:
            args=self.args();args[index][key]=value
            with self.subTest(key=key),self.assertRaises(ValueError):validate(*args)
        args=self.args();args[-1]=args[2]['started']+28800
        with self.assertRaises(ValueError):validate(*args)


if __name__=='__main__':unittest.main()
