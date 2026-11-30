from __future__ import annotations

import fnmatch
import logging
import random
import sys
import time
import traceback
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

from minique.enums import JobStatus
from minique.excs import AlreadyAcquired, AlreadyResulted, InvalidJob
from minique.json import to_json_str
from minique.models.job import Job
from minique.utils import _set_current_job, import_by_string

if TYPE_CHECKING:
    from minique.types import ExcInfo
    from minique.work.worker import Worker


class JobRunner:
    def __init__(self, worker: Worker, job: Job) -> None:
        self.worker = worker
        self.job = job
        self.redis = job.redis
        assert hasattr(self.redis, "hset")  # Smells redisy enough for us.
        self.log: logging.Logger = logging.getLogger(
            f"{__name__}.{str(self.job.id).replace('.', '_')}"
        )
        job.ensure_exists()

    def acquire(self) -> None:
        new_acquisition_info = to_json_str(self.get_acquisition_info(), default=str)
        if not self.redis.hsetnx(self.job.redis_key, "acquired", new_acquisition_info):
            raise AlreadyAcquired(
                f"job {self.job.id} already acquired: {self.job.acquisition_info}"
            )
        self.redis.hset(self.job.redis_key, "status", JobStatus.ACQUIRED.value)
        self.redis.persist(self.job.redis_key)
        try:
            if self.job.affinity:  # Best-effort dequeue this job from sub-queues.
                self.job.dequeue()
        except Exception:
            self.log.warning(
                "failed acquisition dequeue for job %s",
                self.job.id,
                exc_info=True,
            )

    def get_acquisition_info(self) -> dict[str, Any]:
        # Override me in a subclass if you like!
        return {"worker": self.worker.id, "time": time.time()}

    def execute(self) -> Any:
        func = self.get_callable()
        kwargs = self.job.kwargs
        self.log.info("calling %s(%r)", func, kwargs)
        with _set_current_job(job=self.job):
            return func(**kwargs)

    def verify_callable_name(self, name: str) -> bool:
        if not any(
            fnmatch.fnmatch(name, pat) for pat in self.worker.allowed_callable_patterns
        ):
            raise InvalidJob(
                f"Name {name} doesn't match any pattern in {self.worker.allowed_callable_patterns}"
            )
        return True

    def get_callable(self) -> Callable[..., Any]:
        name = self.job.callable_name
        if not self.verify_callable_name(name):
            raise InvalidJob("Invalid job definition")
        value = import_by_string(name)
        if not callable(value):
            raise InvalidJob("Invalid job function")
        return value  # type: ignore[no-any-return]

    def complete(self, success: bool, value: str | bytes, duration: float) -> None:
        assert isinstance(success, bool)
        update_payload = {
            "status": (JobStatus.SUCCESS if success else JobStatus.FAILED).value,
            "duration": float(duration),
        }
        if not self.redis.setnx(self.job.result_redis_key, value):  # pragma: no cover
            raise AlreadyResulted(f"job {self.job.id} already has result")
        self.redis.hset(
            self.job.redis_key,
            mapping=update_payload,  # type: ignore[arg-type]
        )
        # Update expiries to the result TTL for both the job and the result
        self.redis.expire(self.job.result_redis_key, self.job.result_ttl)
        self.redis.expire(self.job.redis_key, self.job.result_ttl)
        if success:
            self.log.info("finished in %f seconds", duration)
        else:
            self.log.warning("errored in %f seconds", duration)

    def run(self) -> None:
        try:
            encoding = self.job.get_encoding()
            self.acquire()
        except AlreadyAcquired:
            # Expected with affinity dual-write: another worker won the same-instant pop
            # race for one of this job's copies. Let the caller (Worker.tick) treat it as
            # a quiet phantom; it is not an error worth reporting.
            raise
        except Exception as exc:
            self.process_exception(sys.exc_info())
            raise exc  # could have had an exception in process_exception  # noqa: TRY201
        stop_exc: BaseException | None = None
        success = False
        encoded_value = encoding.encode({"error": "unknown"})
        start_time = time.time()
        try:
            value = self.execute()
            encoded_value = encoding.encode(value)
            success = True
        except BaseException as exc:  # noqa: BLE001 (BaseException exactly on purpose!)
            success = False
            exc_type, exc_value, _exc_tb = excinfo = sys.exc_info()
            error_value = {
                "exception_type": getattr(exc_type, "__qualname__", None),
                "exception_value": str(exc_value),
                "traceback": traceback.format_exc(),
            }
            encoded_value = encoding.encode(
                error_value,
                failsafe=True,
            )
            if isinstance(exc, self.worker.stop_exceptions):
                # Re-raised once the job is completed, to stop the worker.
                stop_exc = exc
            self.process_exception(excinfo)
        finally:
            end_time = time.time()
            for attempt in range(10):
                try:
                    self.complete(
                        success=success,
                        value=encoded_value,
                        duration=(end_time - start_time),
                    )
                    break
                except AlreadyResulted:
                    self.log.exception("Job %s already has a result", self.job.id)
                    break
                except self.worker.stop_exceptions:
                    raise  # Some (e.g. `BdbQuit`) are `Exception`s; don't retry them.
                except Exception:
                    # https://cloud.google.com/iot/docs/how-tos/exponential-backoff
                    delay = min(30, 2**attempt + random.uniform(0, 1))
                    self.log.warning(
                        "Failed completing job, trying again in %s sec",
                        delay,
                        exc_info=True,
                    )
                    time.sleep(delay)
        if stop_exc is not None:
            raise stop_exc

    def process_exception(self, excinfo: ExcInfo) -> None:
        try:
            context = {"id": str(self.job.id)}
            queue_name = self.job.get_queue_name()
            if queue_name:
                context["queue"] = queue_name
            self.worker.process_exception(excinfo, context=context)
        except Exception:
            self.log.warning("error running process_exception()", exc_info=True)
