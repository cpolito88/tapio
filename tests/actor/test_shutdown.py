"""Shutdown phases: order, concurrency, failures, and the one deadline."""

import asyncio
import logging
from datetime import timedelta

import pytest

from tapio import (
    ActorSystem,
    ActorSystemTerminating,
    Behavior,
    Behaviors,
    Message,
    SupervisorStrategy,
    TapioSettings,
)
from tapio.actor import ActorContext, ActorRef, PostStop, Signal
from tapio.actor.shutdown import (
    BEFORE_THE_TREE,
    CANCEL_GRACE,
    ShutdownPhase,
    ShutdownTask,
)
from tapio.testkit import ManualTime, assert_no_leaked_tasks
from tests.failures import BoomError, Job, eventually
from tests.internals import cell_of

TIMEOUT = timedelta(seconds=10)
GRACE = timedelta(seconds=CANCEL_GRACE)


def recorded(seen: list[str], what: str) -> ShutdownTask:
    """A shutdown task that writes down that it ran."""

    async def task() -> None:
        seen.append(what)

    return task


def stops_loudly(seen: list[str]) -> Behavior[Job]:
    """An actor that writes down when it stops."""

    async def on_message(message: Job) -> Behavior[Job]:
        return Behaviors.same()

    async def on_signal(ctx: ActorContext[Job], signal: Signal) -> Behavior[Job]:
        if isinstance(signal, PostStop):
            seen.append("actor stopped")
        return Behaviors.same()

    return Behaviors.receive_message(on_message, msg_type=Job, on_signal=on_signal)


def system_with(timeout: timedelta = TIMEOUT) -> ActorSystem:
    """A system with a known shutdown deadline."""
    return ActorSystem("shutdown", TapioSettings(shutdown_timeout=timeout))


async def test_the_phases_run_in_order_around_the_tree():
    seen: list[str] = []
    with assert_no_leaked_tasks():
        system = system_with()
        system.spawn(stops_loudly(seen), "actor")
        for phase in reversed(ShutdownPhase):
            system.on_shutdown(phase, "record", recorded(seen, phase.value))

        await system.terminate()

    assert seen == [
        "service-unbind",
        "service-requests-done",
        "cluster-leave",
        "before-actors-stop",
        "actor stopped",
        "close-resources",
    ]


async def test_an_actor_cancelled_at_the_deadline_does_not_get_post_stop():
    seen: list[str] = []
    busy = asyncio.Event()

    async def stuck(message: Job) -> Behavior[Job]:
        busy.set()
        await asyncio.Event().wait()
        return Behaviors.same()

    async def on_signal(ctx: ActorContext[Job], signal: Signal) -> Behavior[Job]:
        seen.append(type(signal).__name__)
        return Behaviors.same()

    with assert_no_leaked_tasks():
        system = system_with(timedelta(milliseconds=50))
        actor = system.spawn(
            Behaviors.receive_message(stuck, msg_type=Job, on_signal=on_signal), "stuck"
        )
        system.on_shutdown(
            ShutdownPhase.CLOSE_RESOURCES, "close", recorded(seen, "closed")
        )
        actor.tell(Job())
        await busy.wait()

        await system.terminate()

    assert seen == ["closed"]


async def test_the_tasks_of_one_phase_run_at_the_same_time():
    first, second = asyncio.Event(), asyncio.Event()

    async def one() -> None:
        first.set()
        await second.wait()

    async def two() -> None:
        second.set()
        await first.wait()

    with assert_no_leaked_tasks():
        system = system_with()
        system.on_shutdown(ShutdownPhase.SERVICE_UNBIND, "one", one)
        system.on_shutdown(ShutdownPhase.SERVICE_UNBIND, "two", two)

        async with asyncio.timeout(5):
            await system.terminate()


async def test_a_task_can_still_talk_to_the_actors_before_they_stop():
    answered = asyncio.Event()

    def answering() -> Behavior[Job]:
        async def on_message(message: Job) -> Behavior[Job]:
            answered.set()
            return Behaviors.same()

        return Behaviors.receive_message(on_message, msg_type=Job)

    with assert_no_leaked_tasks():
        system = system_with()
        worker = system.spawn(answering(), "worker")

        async def drain() -> None:
            worker.tell(Job())
            await answered.wait()

        system.on_shutdown(ShutdownPhase.SERVICE_REQUESTS_DONE, "drain", drain)
        async with asyncio.timeout(5):
            await system.terminate()

    assert answered.is_set()


async def test_a_task_that_fails_is_logged_and_the_rest_still_run(
    caplog: pytest.LogCaptureFixture,
):
    seen: list[str] = []

    async def fails() -> None:
        raise BoomError("no")

    with assert_no_leaked_tasks():
        system = system_with()
        system.on_shutdown(ShutdownPhase.SERVICE_UNBIND, "fails", fails)
        system.on_shutdown(
            ShutdownPhase.SERVICE_UNBIND, "beside", recorded(seen, "beside")
        )
        system.on_shutdown(
            ShutdownPhase.CLOSE_RESOURCES, "after", recorded(seen, "after")
        )

        with caplog.at_level(logging.ERROR, logger="tapio"):
            await system.terminate()

    assert seen == ["beside", "after"]
    assert "shutdown task 'fails' in service-unbind failed" in caplog.text
    assert "BoomError" in caplog.text


async def test_a_task_that_runs_long_is_cancelled_at_the_deadline(
    manual_time: ManualTime, caplog: pytest.LogCaptureFixture
):
    cancelled = asyncio.Event()

    async def hangs() -> None:
        try:
            await asyncio.sleep(3600)
        except asyncio.CancelledError:
            cancelled.set()
            raise

    with assert_no_leaked_tasks():
        system = system_with()
        system.on_shutdown(ShutdownPhase.SERVICE_REQUESTS_DONE, "hangs", hangs)

        with caplog.at_level(logging.WARNING, logger="tapio"):
            terminating = asyncio.create_task(system.terminate())
            await manual_time.advance(TIMEOUT - timedelta(milliseconds=1))
            assert not cancelled.is_set()
            await manual_time.advance(timedelta(milliseconds=1))
            assert cancelled.is_set()
            await manual_time.advance_until(terminating, limit=GRACE * 3)

    assert "'hangs' in service-requests-done did not finish" in caplog.text


async def test_a_phase_that_starts_after_the_deadline_still_gets_the_grace(
    manual_time: ManualTime,
):
    seen: list[str] = []

    async def hangs() -> None:
        await asyncio.sleep(3600)

    async def closes() -> None:
        await asyncio.sleep(CANCEL_GRACE / 2)
        seen.append("closed")

    with assert_no_leaked_tasks():
        system = system_with()
        system.on_shutdown(ShutdownPhase.SERVICE_UNBIND, "hangs", hangs)
        system.on_shutdown(ShutdownPhase.CLOSE_RESOURCES, "pool", closes)

        terminating = asyncio.create_task(system.terminate())
        await manual_time.advance_until(terminating, limit=TIMEOUT + GRACE * 4)

    assert seen == ["closed"]


async def test_a_task_that_ignores_its_cancellation_is_abandoned_after_the_grace(
    manual_time: ManualTime, caplog: pytest.LogCaptureFixture
):
    release = asyncio.Event()

    async def stubborn() -> None:
        try:
            await asyncio.sleep(3600)
        except asyncio.CancelledError:
            await release.wait()

    system = system_with()
    system.on_shutdown(ShutdownPhase.BEFORE_ACTORS_STOP, "stubborn", stubborn)

    with caplog.at_level(logging.WARNING, logger="tapio"):
        terminating = asyncio.create_task(system.terminate())
        await manual_time.advance_until(terminating, limit=TIMEOUT + GRACE * 2)
    release.set()
    await manual_time.advance(timedelta(0))

    assert "'stubborn' in before-actors-stop was still running" in caplog.text


async def test_terminating_twice_runs_each_task_once():
    seen: list[str] = []
    with assert_no_leaked_tasks():
        system = system_with()
        system.on_shutdown(ShutdownPhase.SERVICE_UNBIND, "once", recorded(seen, "once"))

        await asyncio.gather(system.terminate(), system.terminate())
        await system.terminate()

    assert seen == ["once"]


async def test_a_failure_that_reaches_a_guardian_runs_the_phases_too():
    seen: list[str] = []

    async def on_message(message: Job) -> Behavior[Job]:
        raise BoomError("escalated")

    with assert_no_leaked_tasks():
        system = system_with()
        system.on_shutdown(
            ShutdownPhase.CLOSE_RESOURCES, "pool", recorded(seen, "pool")
        )
        failing = system.spawn(
            Behaviors.supervise(
                Behaviors.receive_message(on_message, msg_type=Job)
            ).on_failure(SupervisorStrategy.escalate(), on=BoomError),
            "failing",
        )
        failing.tell(Job())

        with pytest.raises(BoomError):
            await system.when_terminated()

    assert seen == ["pool"]


class Flush(Message):
    """Asks an actor whether it is still there to answer."""

    reply_to: ActorRef[Job]


async def _answer(message: Flush) -> Behavior[Flush]:
    message.reply_to.tell(Job())
    return Behaviors.same()


async def test_actors_still_answer_in_the_phases_after_a_guardian_failure():
    seen: list[str] = []

    async def on_message(message: Job) -> Behavior[Job]:
        raise BoomError("escalated")

    with assert_no_leaked_tasks():
        system = system_with()
        store = system.spawn(Behaviors.receive_message(_answer), "store")
        # Under the guardian that does not fail, which has to wait as well.
        aside = system.spawn_system_actor(Behaviors.receive_message(_answer), "aside")

        def flushing(phase: ShutdownPhase) -> ShutdownTask:
            async def flush() -> None:
                for ref in (store, aside):
                    await ref.ask(lambda to: Flush(reply_to=to), expect=Job)
                seen.append(phase.value)

            return flush

        for phase in BEFORE_THE_TREE:
            system.on_shutdown(phase, "flush", flushing(phase))
        failing = system.spawn(
            Behaviors.supervise(Behaviors.receive_message(on_message)).on_failure(
                SupervisorStrategy.escalate()
            ),
            "failing",
        )
        failing.tell(Job())

        with pytest.raises(BoomError):
            await system.when_terminated()

    assert seen == [phase.value for phase in BEFORE_THE_TREE]


async def test_a_second_failure_during_the_phases_does_not_cut_them_short():
    seen: list[str] = []

    async def on_message(message: Job) -> Behavior[Job]:
        raise BoomError(f"escalated {message.item}")

    with assert_no_leaked_tasks():
        system = system_with()
        store = system.spawn(Behaviors.receive_message(_answer), "store")
        first, second = (
            system.spawn(
                Behaviors.supervise(Behaviors.receive_message(on_message)).on_failure(
                    SupervisorStrategy.escalate()
                ),
                name,
            )
            for name in ("first", "second")
        )

        async def fail_the_second() -> None:
            second.tell(Job(item=2))
            await eventually(lambda: not cell_of(second).is_alive)

        async def flush() -> None:
            await store.ask(lambda to: Flush(reply_to=to), expect=Job)
            seen.append("flushed")

        system.on_shutdown(ShutdownPhase.SERVICE_UNBIND, "fail", fail_the_second)
        system.on_shutdown(ShutdownPhase.BEFORE_ACTORS_STOP, "flush", flush)
        first.tell(Job(item=1))

        # The first failure is the one that ended the system.
        with pytest.raises(BoomError, match="escalated 1"):
            await system.when_terminated()

    assert seen == ["flushed"]


async def test_a_task_cannot_be_added_once_shutdown_has_begun():
    with assert_no_leaked_tasks():
        system = system_with()
        await system.terminate()

        with pytest.raises(ActorSystemTerminating):
            system.on_shutdown(
                ShutdownPhase.CLOSE_RESOURCES, "late", recorded([], "late")
            )


async def test_a_task_needs_a_name_unique_within_its_phase(system: ActorSystem):
    system.on_shutdown(ShutdownPhase.CLOSE_RESOURCES, "pool", recorded([], "pool"))
    system.on_shutdown(ShutdownPhase.SERVICE_UNBIND, "pool", recorded([], "pool"))

    with pytest.raises(ValueError, match="already has a shutdown task named 'pool'"):
        system.on_shutdown(ShutdownPhase.CLOSE_RESOURCES, "pool", recorded([], "pool"))
    with pytest.raises(ValueError, match="needs a name"):
        system.on_shutdown(ShutdownPhase.CLOSE_RESOURCES, "", recorded([], ""))
