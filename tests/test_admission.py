from concurrent.futures import Executor, Future, ThreadPoolExecutor
from queue import Queue
from threading import Barrier, Condition, Event, Thread, get_ident
from typing import Any
from unittest.mock import Mock

import pytest

from bounded_execution import ExecutionEngine
from bounded_execution.admission import AdmissionController


def add(left: int, right: int) -> int:
    return left + right


def wait_for_release(started: Event, release: Event) -> int:
    started.set()
    if not release.wait(timeout=5):
        raise TimeoutError("test task was not released")
    return 42


def test_submit_waits_until_in_flight_capacity_is_released() -> None:
    task_started = Event()
    release_task = Event()
    submit_started = Event()
    submit_finished = Event()
    submitted_futures: Queue[Future[int]] = Queue()
    with ExecutionEngine(
        thread_config={"max_workers": 1, "max_in_flight": 1}
    ) as engine:
        first = engine.submit(
            wait_for_release, task_started, release_task, backend="thread"
        )

        def submit_another_task() -> None:
            submit_started.set()
            try:
                submitted_futures.put(engine.submit(add, 20, 22, backend="thread"))
            finally:
                submit_finished.set()

        producer = Thread(target=submit_another_task)
        producer.start()
        try:
            assert task_started.wait(timeout=5)
            assert submit_started.wait(timeout=5)
            assert not submit_finished.wait(timeout=0.1)
        finally:
            release_task.set()

        assert submit_finished.wait(timeout=5)
        producer.join(timeout=5)
        assert not producer.is_alive()
        assert first.result(timeout=5) == 42
        assert submitted_futures.get_nowait().result(timeout=5) == 42


def test_concurrent_producers_share_the_backend_capacity_limit() -> None:
    producer_count = 10
    max_in_flight = 3
    start_barrier = Barrier(producer_count + 1)
    producers_waiting = Event()
    waiting_producers: set[int] = set()
    accepted: Queue[Future[int]] = Queue()
    submitted: list[Future[int]] = []
    peak_in_flight = 0
    is_open = True

    class AdmissionCondition(Condition):
        def wait(self, timeout: float | None = None) -> bool:
            waiting_producers.add(get_ident())
            if len(waiting_producers) == producer_count - max_in_flight:
                producers_waiting.set()
            return super().wait(timeout)

    condition = AdmissionCondition()
    admission = AdmissionController(
        max_in_flight=max_in_flight, condition=condition, is_open=lambda: is_open
    )

    def accept_task(*_args: Any) -> Future[int]:
        nonlocal peak_in_flight
        future: Future[int] = Future()
        submitted.append(future)
        peak_in_flight = max(peak_in_flight, sum(not task.done() for task in submitted))
        accepted.put(future)
        return future

    executor = Mock(spec=Executor)
    executor.submit.side_effect = accept_task

    def produce() -> Future[int]:
        start_barrier.wait(timeout=5)
        return admission.submit(executor, add, 20, 22)

    with ThreadPoolExecutor(max_workers=producer_count) as producers:
        attempts = [producers.submit(produce) for _ in range(producer_count)]
        try:
            start_barrier.wait(timeout=5)
            assert producers_waiting.wait(timeout=5)
            assert accepted.qsize() == max_in_flight

            for _ in attempts:
                accepted.get(timeout=5).set_result(42)

            assert [
                attempt.result(timeout=5).result(timeout=5) for attempt in attempts
            ] == [42] * producer_count
            assert peak_in_flight == max_in_flight
        finally:
            with condition:
                is_open = False
                condition.notify_all()


def test_task_failure_releases_in_flight_capacity() -> None:
    def fail() -> None:
        raise ValueError("task failed")

    with ExecutionEngine(
        thread_config={"max_workers": 1, "max_in_flight": 1}
    ) as engine:
        failed = engine.submit(fail, backend="thread")
        with pytest.raises(ValueError, match="task failed"):
            failed.result(timeout=5)

        assert engine.submit(add, 1, 2, backend="thread").result(timeout=5) == 3


def test_cancelling_queued_task_releases_in_flight_capacity() -> None:
    task_started = Event()
    release_task = Event()
    with ExecutionEngine(
        thread_config={"max_workers": 1, "max_in_flight": 2}
    ) as engine:
        try:
            running = engine.submit(
                wait_for_release, task_started, release_task, backend="thread"
            )
            assert task_started.wait(timeout=5)

            queued = engine.submit(add, 1, 2, backend="thread")
            assert queued.cancel()
            next_task = engine.submit(add, 20, 22, backend="thread")
        finally:
            release_task.set()

        assert running.result(timeout=5) == 42
        assert next_task.result(timeout=5) == 42


def test_native_submission_failure_releases_reserved_capacity() -> None:
    admission = AdmissionController(
        max_in_flight=1,
        condition=Condition(),
        is_open=lambda: True,
    )
    executor: Any = Mock(spec=Executor)
    completed: Future[int] = Future()
    completed.set_result(42)
    executor.submit.side_effect = [RuntimeError("executor rejected task"), completed]

    with pytest.raises(RuntimeError, match="executor rejected task"):
        admission.submit(executor, add, 20, 22)

    assert admission.submit(executor, add, 20, 22).result() == 42
