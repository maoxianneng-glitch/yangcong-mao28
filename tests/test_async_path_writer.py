import asyncio
import json
import os
import tempfile
import threading
import unittest
from unittest.mock import patch, Mock

from core.path_writer import PathWriter
from core.paper_shadow_path import save_paths
from core.state import AppState


class AsyncPathWriterTests(unittest.IsolatedAsyncioTestCase):
    async def test_stopped_worker_is_visible_and_flush_cannot_wait_forever(self):
        writer = PathWriter({'live':('/unused',lambda:{})})
        writer.task.cancel()
        await asyncio.gather(writer.task,return_exceptions=True)
        self.assertFalse(await asyncio.wait_for(writer.flush(),.2))
        self.assertFalse(await writer.close())
        self.assertEqual(writer.health()['last_error'],'writer_cancelled')

    async def test_slow_disk_does_not_block_loop_and_latest_delete_is_not_resurrected(self):
        started, release = threading.Event(), threading.Event()
        current = {'old': {'candidate_id':'old', 'returns':{'1m':.1}}}
        frozen, active, maximum = [], 0, 0
        def slow_save(rows, *, path):
            nonlocal active, maximum
            active += 1; maximum = max(active, maximum)
            frozen.append(rows)
            if len(frozen)==1:
                started.set(); release.wait(3)
            try:
                return save_paths(rows, path=path)
            finally:
                active -= 1
        with tempfile.TemporaryDirectory() as directory, patch('core.path_writer.save_paths', side_effect=slow_save):
            target = os.path.join(directory,'paths.json')
            writer = PathWriter({'live':(target,lambda:current)})
            try:
                writer.request('live')
                self.assertTrue(await asyncio.to_thread(started.wait, 2))
                for _ in range(10):
                    await asyncio.sleep(.001)
                current['old']['returns']['1m'] = .9
                self.assertEqual(frozen[0]['old']['returns']['1m'], .1)
                current.clear(); current['new'] = {'candidate_id':'new'}
                for _ in range(100):writer.request('live')
                release.set()
                self.assertTrue(await asyncio.wait_for(writer.flush(), 2))
                with open(target) as file: self.assertEqual(json.load(file), [{'candidate_id':'new'}])
                self.assertEqual(maximum,1)
                self.assertEqual(len(frozen),2)
            finally:
                release.set(); await writer.close()

    async def test_failed_checkpoint_is_visible_and_periodic_request_retries(self):
        with tempfile.TemporaryDirectory() as directory:
            writer = PathWriter({'live':(os.path.join(directory,'p.json'),lambda:{'a':{'v':1}})})
            try:
                with patch('core.path_writer.save_paths', return_value=False):
                    writer.request('live')
                    self.assertFalse(await writer.flush())
                self.assertEqual(writer.health()['errors'],1)
                writer.request('live'); self.assertTrue(await writer.flush())
                self.assertEqual(writer.health()['failed'],[])
            finally:
                self.assertTrue(await writer.close())

    async def test_live_checkpoint_integration_and_final_flush(self):
        from core.live_micro import _persist_live_paths, _persist_entry_decision_paths
        with tempfile.TemporaryDirectory() as directory, \
             patch('core.live_micro._PATH_FILE',os.path.join(directory,'live.json')), \
             patch('core.live_micro._ENTRY_DECISION_PATH_FILE',os.path.join(directory,'decision.json')):
            state=AppState()
            state.live_micro_paths={'a':{'candidate_id':'a'}}
            state.live_entry_decision_paths={'b':{'candidate_id':'b'}}
            self.assertTrue(_persist_live_paths(state))
            self.assertTrue(_persist_entry_decision_paths(state))
            self.assertTrue(await state.live_path_writer.flush())
            state.live_micro_paths.clear()
            self.assertTrue(await state.live_path_writer.close())
            with open(os.path.join(directory,'live.json')) as file:self.assertEqual(json.load(file),[])
            with open(os.path.join(directory,'decision.json')) as file:self.assertEqual(json.load(file),[{'candidate_id':'b'}])
            self.assertFalse(_persist_live_paths(state))

    async def test_completed_decision_is_not_committed_or_removed_before_durable_checkpoint(self):
        from core.live_micro import poll_live_paths
        from core.paper_shadow_path import new_path_track
        entered, release = threading.Event(), threading.Event()
        def delayed(rows, *, path):
            entered.set(); release.wait(3)
            return save_paths(rows,path=path)
        with tempfile.TemporaryDirectory() as directory, \
             patch('core.live_micro._PATH_FILE',os.path.join(directory,'live.json')), \
             patch('core.live_micro._ENTRY_DECISION_PATH_FILE',os.path.join(directory,'decision.json')), \
             patch('core.path_writer.save_paths',side_effect=delayed), \
             patch('core.live_micro.record_entry_decision_path',return_value='stored') as stored:
            state=AppState()
            track=new_path_track(symbol='T',candidate_id='c|reject',entry_price=1,opened_at=10)
            track.update(done=True,horizons_complete=True)
            state.live_entry_decision_paths={'c|reject':track}
            try:
                poll_live_paths(state,now=20)
                self.assertIn('c|reject',state.live_entry_decision_paths)
                stored.assert_not_called()
                self.assertTrue(await asyncio.to_thread(entered.wait,2))
                release.set();await state.live_path_writer.flush()
                poll_live_paths(state,now=21)
                stored.assert_called_once()
                self.assertNotIn('c|reject',state.live_entry_decision_paths)
            finally:
                release.set();await state.live_path_writer.close()
