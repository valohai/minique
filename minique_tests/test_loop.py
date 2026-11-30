from __future__ import annotations

import logging
from typing import TYPE_CHECKING
from unittest.mock import Mock

from minique.api import enqueue
from minique.enums import JobStatus
from minique.work.job_runner import JobRunner
from minique.work.worker import Worker
from minique_tests.jobs import StopWorkerRequest
from minique_tests.worker import TestWorker

if TYPE_CHECKING:
    from minique.types import RedisClient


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


class StoppableTestWorker(TestWorker):
    stop_exceptions = (KeyboardInterrupt, StopWorkerRequest)

    def on_empty_tick(self) -> None:
        self.stop()  # So a regression ends the test instead of hanging it.


def test_loop_stop_exception_from_job(redis: RedisClient, random_queue_name: str):
    stopper = enqueue(
        redis, random_queue_name, "minique_tests.jobs.job_that_stops_worker"
    )
    later = enqueue(
        redis,
        random_queue_name,
        "minique_tests.jobs.sum_positive_values",
        {"a": 1, "b": 2},
    )
    StoppableTestWorker.for_queue_names(redis, random_queue_name).loop()
    # The stopping job is still completed (as failed) before the worker stops...
    assert stopper.status == JobStatus.FAILED
    assert (stopper.result or {})["exception_type"] == "StopWorkerRequest"
    # ... and the worker stops before running the next job.
    assert later.status == JobStatus.NONE


class StopOnCompleteJobRunner(JobRunner):
    raised = False

    def complete(self, success: bool, value: str | bytes, duration: float) -> None:
        if not StopOnCompleteJobRunner.raised:
            # Raise just once, so a regression (retrying it) fails fast instead of backing off for minutes.
            StopOnCompleteJobRunner.raised = True
            raise StopWorkerRequest("time to go, mid-completion")
        super().complete(success=success, value=value, duration=duration)


def test_loop_stop_exception_from_job_completion(
    redis: RedisClient, random_queue_name: str
):
    first = enqueue(
        redis,
        random_queue_name,
        "minique_tests.jobs.sum_positive_values",
        {"a": 1, "b": 2},
    )
    later = enqueue(
        redis,
        random_queue_name,
        "minique_tests.jobs.sum_positive_values",
        {"a": 3, "b": 4},
    )
    worker = StoppableTestWorker.for_queue_names(redis, random_queue_name)
    worker.job_runner_class = StopOnCompleteJobRunner
    worker.loop()
    # The stop exception isn't retried as a completion failure; the worker stops at once.
    assert first.status == JobStatus.ACQUIRED
    assert later.status == JobStatus.NONE
