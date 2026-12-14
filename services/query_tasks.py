"""Bounded read-only jobs without changing Telegram update concurrency."""
import asyncio
import logging

log = logging.getLogger('bot')


class ReadOnlyQueries:
    def __init__(self, state):
        self.state = state
        self.tasks = {}

    def start(self, user_id, factory):
        if user_id in self.tasks:
            return False
        task = asyncio.create_task(factory(), name='telegram_read_query')
        self.tasks[user_id] = task
        self.state.track_background_task(task)

        def finished(done):
            if self.tasks.get(user_id) is done:
                self.tasks.pop(user_id, None)
            if not done.cancelled():
                error = done.exception()
                if error is not None:
                    log.error('Telegram只读查询失败: %s', error,
                              exc_info=(type(error), error, error.__traceback__))

        task.add_done_callback(finished)
        return True
