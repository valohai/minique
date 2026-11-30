from __future__ import annotations

import logging
from unittest.mock import Mock

from minique.work.worker import Worker


class FlakyWorker(Worker):
    def __init__(self, outcomes: list) -> None:
        super().__init__(redis=Mock(), queues=[])
        # Exceptions are raised, anything else is returned as the job.
        self.outcomes = iter(outcomes)
        self.empty_ticks = 0
        self.waits: list[float] = []
        self.stop_event.wait = self.waits.append  # type: ignore[method-assign,assignment]

    def tick(self):
        try:
            outcome = next(self.outcomes)
        except StopIteration:
            self.stop()
            return None
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    def on_empty_tick(self) -> None:
        self.empty_ticks += 1


def test_loop_error_backoff(caplog):
    caplog.set_level(logging.WARNING, logger="minique")
    err = ConnectionError("nope")
    worker = FlakyWorker([err, err, err, err, err, Mock(), None, err])
    worker.loop()
    assert worker.waits == [1, 2, 4, 8, 10, 1]  # doubles, caps, resets after success
    assert worker.empty_ticks == 2  # the `None` outcome, and the stopping tick
    assert [r.levelname for r in caplog.records] == [
        "ERROR",
        "WARNING",
        "WARNING",
        "WARNING",
        "WARNING",
        "ERROR",
    ]
