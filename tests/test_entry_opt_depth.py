"""Offline USD-M sequence, recovery, capacity and real confirmation checks."""
import asyncio
import copy
from decimal import Decimal
from types import SimpleNamespace
import time
import unittest
from unittest.mock import AsyncMock, patch

import ccxt.pro as ccxtpro

from core.entry_opt_depth import DepthBook, DepthFault, DepthSupervisor, SnapshotBudget, MAX_BUFFER, DEPTH_SOURCE
from core.entry_opt_live import LiveEntryFilter, confirmation_quote_loop
from core.entry_opt_quotes import BinanceQuoteSubscriptions
from core.entry_opt_evidence import build_evidence
from core.entry_opt_diagnostics import confirmation_input_health


def live():
    return LiveEntryFilter(SimpleNamespace(live_confirmation_policy='QUALITY_PRICE'), depth_history=True)


def event(u=100, pu=99, source=0, first=None, bids=None, asks=None):
    return dict(e='depthUpdate', s='AAAUSDT', U=u if first is None else first, u=u, pu=pu, E=source,
                b=[] if bids is None else bids, a=[] if asks is None else asks)


def snapshot(nonce=100):
    return dict(lastUpdateId=nonce, bids=[['100','1'],['99','1'],['98','1']],
                asks=[['101','1'],['102','1'],['103','1']])


def ready_book():
    book = DepthBook()
    book.ingest(event(), 0)
    book.install(snapshot(), 0)
    return book


def feed(l, until=24900, symbol='A'):
    for i, t in enumerate(range(0, until+1, 100)):
        mid = Decimal('100') if t % 10000 == 0 else Decimal('99' if t < 10000 else '99.8')
        if t >= 20000:
            mid = Decimal('100.4')
        l.ingest_depth_sample(symbol, mid-Decimal('.01'), mid+Decimal('.01'), t, t, i+1)
        l.ingest_quote(symbol, '100.39', '100.41', t, t, packet_observed=True)


class BookTests(unittest.TestCase):
    def test_snapshot_accepts_actual_ccxt_rest_decoder_number_strings(self):
        exchange=ccxtpro.binanceusdm()
        decoded=exchange.parse_json(exchange.json(snapshot()))
        self.assertIsInstance(decoded['lastUpdateId'],str)
        b=DepthBook();b.ingest(event(),0);b.install(decoded,0)
        self.assertEqual(b.state,'LIVE')
        self.assertEqual(b.nonce,100)
        for bad in ('100.5','-1','NaN',True):
            b=DepthBook();b.ingest(event(),0)
            with self.assertRaises(DepthFault):b.install(dict(snapshot(),lastUpdateId=bad),0)

    def test_buffered_payload_is_frozen_at_receipt(self):
        b=DepthBook();packet=event(bids=[['100','0']])
        b.ingest(packet,0);packet['b'][0][1]='2'
        b.install(snapshot(),0)
        self.assertEqual(b.best()[0],Decimal('99'))

    def test_global_waiting_capacity_limits_total_retained_levels(self):
        l=live();d=DepthSupervisor(l,None)
        rows=[['99','1']]*4096
        for i in range(9):
            s=str(i);d.add(s);d.ingest(s,event(bids=rows),0)
        self.assertLessEqual(sum(b.buffer_levels for b in d.books.values()),32768)
        self.assertEqual(d.books['8'].reason,'global_depth_buffer_capacity')

    def test_snapshot_bridge_then_strict_pu_chain(self):
        b = ready_book()
        self.assertEqual(b.state, 'LIVE')
        self.assertTrue(b.ingest(event(101, 100, 100, bids=[['100','0'],['99.5','2']]), 100))
        self.assertEqual(b.best(), (Decimal('99.5'), Decimal('101')))
        with self.assertRaisesRegex(DepthFault, 'sequence_gap'):
            b.ingest(event(103, 102, 200), 200)

    def test_duplicate_does_not_renew_source_time(self):
        b = ready_book()
        self.assertFalse(b.ingest(event(source=1000), 1000))
        self.assertEqual(b.source_ms, 0)

    def test_snapshot_ahead_of_buffer_waits_for_bridge(self):
        b = DepthBook()
        b.ingest(event(), 0)
        b.install(snapshot(103), 100)
        self.assertFalse(b.linked)
        self.assertEqual(b.state, 'SYNCING')
        self.assertTrue(b.ingest(event(104, 100, 200, first=101), 200))
        self.assertEqual(b.nonce, 104)

    def test_snapshot_behind_stream_cannot_be_installed(self):
        b = DepthBook()
        b.ingest(event(105, 104), 0)
        with self.assertRaisesRegex(DepthFault, 'does_not_bridge'):
            b.install(snapshot(100), 0)

    def test_future_or_reversed_source_time_cannot_publish(self):
        for e, received in [(event(101,100,200),100), (event(101,100,0),100)]:
            b = ready_book()
            b.ingest(event(101,100,100),100)
            if e['E'] == 0:
                e.update(u=102,pu=101,U=102)
            with self.assertRaises(DepthFault):
                b.ingest(e, received)

    def test_unknown_frontier_is_never_promoted_to_best(self):
        b = ready_book()
        with self.assertRaisesRegex(DepthFault, 'frontier'):
            b.ingest(event(101,100,100,bids=[['100','0'],['99','0'],['97','5']]),100)

    def test_level_and_waiting_buffer_are_bounded(self):
        b = DepthBook()
        for i in range(MAX_BUFFER*3):
            b.ingest(event(100+i,99+i,i),i)
        self.assertLessEqual(len(b.buffer),MAX_BUFFER)
        self.assertGreater(b.revision,0)
        b = ready_book()
        updates=[[str(Decimal('99.001')+Decimal(i)/1000),'1'] for i in range(512)]
        with self.assertRaisesRegex(DepthFault,'capacity'):
            b.ingest(event(101,100,100,bids=updates),100)


class DepthFilterTests(unittest.TestCase):
    def test_price_gate_uses_depth_history_and_independent_fresh_bbo(self):
        l = live();feed(l)
        row=l.evaluate('A','native','100',24999)
        self.assertEqual(row['quality'][0]['status'],'selected')
        self.assertEqual(row['evidence']['history_source'],DEPTH_SOURCE)
        self.assertEqual(row['evidence']['feature_asof_ms'],20000)
        self.assertEqual(row['evidence']['data_asof_ms'],19900)
        self.assertEqual(row['evidence']['d_prev'],'0.01')
        self.assertEqual(row['evidence']['d_recent'],'0.002')
        self.assertTrue(all(r['history_source']==DEPTH_SOURCE for r in row['inputs'] if r['kind']=='bar'))
        self.assertEqual(row['legacy']['candidate_id'],'native')
        self.assertEqual(l.health()['history_source'],DEPTH_SOURCE)

    def test_generation_change_and_invalid_bbo_cannot_resurrect_old_data(self):
        l=live();feed(l)
        l.ingest_depth_sample('A',100,101,25000,25000,1,generation='reconnected')
        self.assertEqual(l.evaluate('A','native','100',25000)['quality'][0]['status'],'unknown')
        self.assertEqual(len(l.series['A']['bars']),0)
        self.assertFalse(l.ingest_quote('A',102,101,25001,25001))
        self.assertFalse(l.ingest_quote('A',100,101,24800,25002))
        self.assertNotIn('A',l.bbo_quotes)

    def test_bbo_updates_do_not_change_historical_mid_lows(self):
        l=live();feed(l)
        before=copy.deepcopy(l.series)
        l.ingest_quote('A','1','2',24950,24950)
        self.assertEqual(l.series,before)
        self.assertEqual(l.evaluate('A','native','100',24999)['quality'][0]['status'],'skipped')

    def test_each_stream_must_be_fresh_independently(self):
        for only in ('depth','bbo'):
            l=live();feed(l,22000)
            if only=='depth':l.ingest_depth_sample('A','100.39','100.41',24900,24900,999)
            else:l.ingest_quote('A','100.39','100.41',24900,24900)
            row=l.evaluate('A','native','100',24999)
            self.assertEqual(row['quality'][0]['status'],'unknown')

    def test_sequence_proof_can_cover_quiet_interval_without_backdating_ticks(self):
        l=live();feed(l,22000)
        # The supervisor supplies only linked sequence events. The 7-second
        # interval has no skipped depth batches; hold the known sampled book.
        l.ingest_depth_sample('A','100.39','100.41',29000,29000,999)
        l.ingest_quote('A','100.39','100.41',29000,29000)
        e=l.price_snapshot('A',100,29000)['evidence']
        self.assertEqual(e['price_quality'],'valid')
        self.assertEqual(e['feature_asof_ms'],25000)
        self.assertEqual(l.series['A']['bar']['quote_count'],1)
        self.assertEqual(l.series['A']['bar']['mid_open'],'100.4')

    def test_gap_resets_only_affected_symbol_and_cannot_be_healed_by_bbo(self):
        l=live();feed(l)
        l.ingest_depth_sample('B',100,101,0,0,1)
        other=copy.deepcopy(l.series['B'])
        l.invalidate_depth('A','depth_sequence_gap')
        l.ingest_quote('A','100.39','100.41',25000,25000)
        self.assertEqual(l.evaluate('A','native','100',25000)['quality'][0]['status'],'unknown')
        self.assertEqual(l.series['B'],other)
        l.ingest_depth_sample('A',100,101,25000,25000,1000)
        self.assertEqual(l.evaluate('A','next','100',25000)['quality'][0]['status'],'unknown')

    def test_wrong_source_or_future_proof_cannot_repair_window(self):
        l=live();feed(l)
        row=l.price_snapshot('A',100,24999)
        for key,value in [('history_source','binance_usdm_bookTicker'),('coverage_received_ms',25000),
                          ('coverage_contract','bookticker_packet_v1')]:
            raw=copy.deepcopy(row['inputs'])
            next(r for r in raw if r['kind']=='bar' and r['start_ms']==15000)[key]=value
            e=build_evidence(raw,row['input_cutoff_seq'],dict(l.config,run_epoch=l.run_epoch,decision_ms=24999))
            if key=='history_source':self.assertEqual(e['price_quality'],'unknown')
            else:self.assertEqual(e['feature_asof_ms'],19900)

    def test_health_and_frozen_decision_are_immutable(self):
        l=live();feed(l)
        l.quote_streams.update(running=True,connections=1)
        frozen=l.price_snapshot('A',100,24999)
        before=copy.deepcopy(l.series);seq=l.seq
        self.assertEqual(confirmation_input_health(l,['A'],enabled=True,now_ms=24999)['ready_symbols'],1)
        self.assertEqual((l.series,l.seq),(before,seq))
        l.ingest_depth_sample('A',1,2,25000,25000,999)
        self.assertEqual(frozen['evidence']['d_recent'],'0.002')


class SnapshotTests(unittest.IsolatedAsyncioTestCase):
    async def test_one_global_slot_and_no_burst(self):
        release=asyncio.Event()
        async def get(params):await release.wait();return snapshot()
        client=SimpleNamespace(fapiPublicGetDepth=AsyncMock(side_effect=get))
        budget=SnapshotBudget()
        task=asyncio.create_task(budget.fetch(client,'AAAUSDT'))
        await asyncio.sleep(.01)
        budget.next_at=0
        self.assertIsNone(await budget.fetch(client,'BBBUSDT'))
        release.set();await task
        self.assertEqual(client.fapiPublicGetDepth.await_count,1)

    async def test_cancelled_old_request_keeps_slot_until_it_really_ends(self):
        release=asyncio.Event();cancelled=asyncio.Event()
        async def get(params):
            try:await release.wait()
            except asyncio.CancelledError:
                cancelled.set();await release.wait()
            return snapshot()
        client=SimpleNamespace(fapiPublicGetDepth=get)
        budget=SnapshotBudget();task=asyncio.create_task(budget.fetch(client,'AAAUSDT'))
        await asyncio.sleep(.01);task.cancel()
        await asyncio.gather(task,return_exceptions=True)
        await asyncio.wait_for(cancelled.wait(),1)
        budget.next_at=0
        self.assertIsNone(await budget.fetch(client,'BBBUSDT'))
        release.set();await budget.inflight

    async def test_rate_limit_pauses_and_ban_stops_snapshots(self):
        for message in ('HTTP 429','HTTP 418 IP banned'):
            client=SimpleNamespace(fapiPublicGetDepth=AsyncMock(side_effect=RuntimeError(message)))
            budget=SnapshotBudget()
            with self.assertRaises(RuntimeError):await budget.fetch(client,'AAAUSDT')
            if '418' in message:
                self.assertTrue(budget.disabled);budget.next_at=0
            else:self.assertGreater(budget.next_at,time.monotonic()+59)
            self.assertIsNone(await budget.fetch(client,'AAAUSDT'))
            self.assertEqual(client.fapiPublicGetDepth.await_count,1)

    async def test_shared_ip_usage_pauses_admission(self):
        client=SimpleNamespace(fapiPublicGetDepth=AsyncMock(return_value=snapshot()),
                               last_response_headers={'x-mbx-used-weight-1m':'1300'})
        budget=SnapshotBudget();await budget.fetch(client,'AAAUSDT')
        self.assertGreater(budget.next_at,time.monotonic()+59)

    async def test_snapshot_replay_is_available_now_not_at_old_packet_times(self):
        l=live();client=SimpleNamespace(market=lambda s:{'id':'AAAUSDT'},
             fapiPublicGetDepth=AsyncMock(return_value=snapshot()))
        d=DepthSupervisor(l,client);d.add('A')
        d.ingest('A',event(source=1000),1000)
        with patch('core.entry_opt_depth.time.time',return_value=22):
            task=asyncio.create_task(d.run_snapshots())
            try:
                for _ in range(100):
                    if d.snapshots:break
                    await asyncio.sleep(.001)
                self.assertEqual(d.snapshots,1)
                self.assertNotIn('A',l.series) # stale replay cannot seed past windows
                d.ingest('A',event(101,100,22000),22000)
                self.assertEqual(l.series['A']['started_ms'],22000)
                self.assertEqual(len(l.series['A']['bars']),0)
            finally:
                d.retired=True;task.cancel();await asyncio.gather(task,return_exceptions=True)

    async def test_late_snapshot_cannot_resurrect_removed_symbol(self):
        l=live();started=asyncio.Event();release=asyncio.Event()
        async def get(params):started.set();await release.wait();return snapshot()
        client=SimpleNamespace(market=lambda s:{'id':'AAAUSDT'},fapiPublicGetDepth=get)
        d=DepthSupervisor(l,client);d.add('A');d.ingest('A',event(),0)
        task=asyncio.create_task(d.run_snapshots())
        try:
            await asyncio.wait_for(started.wait(),1)
            d.remove('A');d.add('A');release.set()
            await asyncio.sleep(.03)
            self.assertEqual(d.snapshots,0)
            self.assertNotIn('A',l.series)
            self.assertIsNone(d.books['A'].nonce)
        finally:
            release.set();d.retired=True;task.cancel();await asyncio.gather(task,return_exceptions=True)


class DepthEngineTests(unittest.TestCase):
    def test_native_r45_signal_queue_and_auxiliary_depth_gap_fallback(self):
        from entry_opt_helpers import confirmation_engine,emit_confirmation,SYMBOL
        for gap in (False,True):
            eng=confirmation_engine(valid=False)
            l=live();feed(l,until=22000,symbol=SYMBOL)
            eng.state.entry_opt_filter=l
            if gap:l.invalidate_depth(SYMBOL,'depth_sequence_gap')
            emit_confirmation(eng)
            self.assertEqual(eng.state.signal_queue.qsize(),1)
            signal=eng.state.signal_queue.get_nowait()
            self.assertEqual(signal.candidate_id,'cid')
            self.assertEqual(signal.setup_type,'double_bottom')
            self.assertEqual(eng.state.entry_opt_diagnostics.health()['legacy_fallbacks'],int(gap))


class ProductionDepthLoopTests(unittest.IsolatedAsyncioTestCase):
    async def test_real_ccxt_handlers_snapshot_warmup_batch_and_gap(self):
        exchange=ccxtpro.binanceusdm({'newUpdates':True,'enableRateLimit':True})
        symbol='AAA/USDT:USDT'
        exchange.set_markets([dict(id='AAAUSDT',symbol=symbol,base='AAA',quote='USDT',settle='USDT',
            type='swap',spot=False,swap=True,future=False,linear=True,inverse=False,active=True,
            contract=True,lowercaseId='aaausdt')])
        futures={};subscriptions={};requests=[]
        def resolve(value,key):
            f=futures.pop(key,None)
            if f is not None and not f.done():f.set_result(value)
        sock=SimpleNamespace(url='wss://fstream.binance.com/public/ws/0',futures=futures,
                             subscriptions=subscriptions,resolve=resolve,close=AsyncMock())
        exchange.clients={sock.url:sock}
        async def wire(url,hashes,message,subscribe_hashes=None,subscription=None):
            for h in subscribe_hashes or []:
                if h not in subscriptions:requests.append(dict(message));subscriptions[h]=subscription
            return await futures.setdefault(hashes[0],asyncio.get_running_loop().create_future())
        exchange.watch_multiple=wire
        seed=dict(lastUpdateId=100,bids=[['99.99','1'],['98','1']],asks=[['100.01','1'],['103','1']])
        exchange.fapiPublicGetDepth=AsyncMock(return_value=exchange.parse_json(exchange.json(seed)))
        l=live();state=SimpleNamespace(watchlist=[symbol],entry_opt_filter=l)
        task=asyncio.create_task(confirmation_quote_loop(state,
            SimpleNamespace(live_confirmation_policy='QUALITY_PRICE'),lambda:exchange))
        async def until(predicate):
            deadline=asyncio.get_running_loop().time()+2
            while not predicate():
                if asyncio.get_running_loop().time()>deadline:raise AssertionError('loop did not progress')
                await asyncio.sleep(.005)
        try:
            await until(lambda:len(subscriptions)==2)
            with patch('time.time',return_value=0):
                exchange.handle_order_book(sock,event())
                await until(lambda:l.depth_supervisor.snapshots==1)
            old_bid,old_ask='99.99','100.01'
            for i,t in enumerate(range(100,22001,100),start=101):
                mid=Decimal('100') if t%10000==0 else Decimal('99' if t<10000 else '99.8')
                if t>=20000:mid=Decimal('100.4')
                bid,ask=str(mid-Decimal('.01')),str(mid+Decimal('.01'))
                with patch('time.time',return_value=t/1000):
                    exchange.handle_order_book(sock,event(i,i-1,t,
                        bids=[[old_bid,'0'],[bid,'1']],asks=[[old_ask,'0'],[ask,'1']]))
                    exchange.handle_bids_asks(sock,dict(e='bookTicker',E=t,s='AAAUSDT',
                        b='100.39',a='100.41',B='1',A='1',u=i))
                old_bid,old_ask=bid,ask
            row=l.evaluate(symbol,'native','100',22000)
            self.assertEqual(row['quality'][0]['status'],'selected')
            self.assertEqual(row['evidence']['d_prev'],'0.01')
            self.assertEqual(l.snapshot_budget.requests,1)
            with patch('time.time',return_value=22.1):
                exchange.handle_order_book(sock,event(999,998,22100))
            self.assertNotIn(symbol,l.series)
            self.assertEqual(l.evaluate(symbol,'gap','100',22100)['quality'][0]['status'],'unknown')
        finally:
            task.cancel();await asyncio.gather(task,return_exceptions=True)
        self.assertFalse(l.quote_streams['running'])
        self.assertEqual(l.bbo_quotes,{})


class NativeDepthAdapterTests(unittest.IsolatedAsyncioTestCase):
    async def test_real_ack_dispatch_cleans_only_owned_depth_subscription(self):
        exchange=ccxtpro.binanceusdm({'newUpdates':True})
        symbol='AAA/USDT:USDT'
        exchange.set_markets([dict(id='AAAUSDT',symbol=symbol,base='AAA',quote='USDT',settle='USDT',
            type='swap',spot=False,swap=True,future=False,linear=True,inverse=False,active=True,
            contract=True,lowercaseId='aaausdt')])
        futures={};subs={'other':{'id':'keep'}}
        def resolve(value,key):
            f=futures.pop(key,None)
            if f is not None and not f.done():f.set_result(value)
        sock=SimpleNamespace(subscriptions=subs,futures=futures,resolve=resolve,close=AsyncMock())
        exchange.clients={'wire':sock}
        def wire(url,hashes,message,subscribe_hashes,subscription):
            for key in subscribe_hashes:subs[key]=subscription
            f=asyncio.get_running_loop().create_future();futures[hashes[0]]=f
            if message['method']=='UNSUBSCRIBE':
                asyncio.get_running_loop().call_soon(exchange.handle_subscription_status,sock,
                                                     {'id':message['id'],'result':None})
            else:resolve(True,hashes[0])
            return f
        exchange.watch_multiple=wire
        adapter=BinanceQuoteSubscriptions(exchange,on_depth=lambda *args:None)
        try:
            await adapter.watch_depth(symbol)
            await adapter.unsubscribe_depth([symbol])
            self.assertEqual(subs,{'other':{'id':'keep'}})
            self.assertEqual(adapter.depth_symbols,{})
            self.assertEqual(adapter.depth_tokens,{})
            self.assertEqual(sum(exchange.options['numSubscriptionsByStream'].values()),0)
        finally:await exchange.close()

    async def test_native_subscription_churn_shares_one_socket_and_refunds_depth(self):
        exchange=ccxtpro.binanceusdm({'newUpdates':True})
        symbols=[f'M{i}/USDT:USDT' for i in range(30)]
        exchange.set_markets([dict(id=f'M{i}USDT',symbol=s,base=f'M{i}',quote='USDT',settle='USDT',
            type='swap',spot=False,swap=True,future=False,linear=True,inverse=False,active=True,
            contract=True,lowercaseId=f'm{i}usdt') for i,s in enumerate(symbols)])
        requests=[];packets=[]
        async def wire(url,hashes,message,*args):
            requests.append((url,dict(message)))
            if message['method']=='UNSUBSCRIBE':return True
            if hashes[0].startswith('yc_depth:'):return True
            return {'symbol':symbols[0]}
        exchange.watch_multiple=wire
        exchange.fapiPublicGetDepth=AsyncMock(side_effect=AssertionError('automatic REST prohibited'))
        adapter=BinanceQuoteSubscriptions(exchange,on_depth=lambda *args:packets.append(args))
        try:
            await exchange.watch_bids_asks([symbols[0]])
            await adapter.watch_depth(symbols[0])
            for s in symbols[1:]:
                await exchange.watch_bids_asks([s]);await adapter.watch_depth(s)
                await adapter.unsubscribe([s])
            self.assertEqual(len({u for u,_ in requests}),1)
            self.assertIn('/public/ws/',requests[0][0])
            self.assertEqual(sum(exchange.options['numSubscriptionsByStream'].values()),2)
            self.assertEqual(len(exchange.options['streamBySubscriptionsHash']),2)
            sock=SimpleNamespace(resolve=lambda *args:None)
            adapter.handle_depth(sock,event())  # unknown market excluded
            adapter.handle_depth(sock,dict(event(),s='M0USDT'))
            self.assertEqual(len(packets),1)
            adapter.retire();adapter.handle_depth(sock,dict(event(),s='M0USDT'))
            self.assertEqual(len(packets),1)
            exchange.fapiPublicGetDepth.assert_not_called()
        finally:await exchange.close()
