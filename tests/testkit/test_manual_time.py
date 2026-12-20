"""Tests for manual time: a virtual clock that only the test moves."""

import asyncio
import socket
import time
from datetime import timedelta

import pytest

from tapio import (
    ActorRef,
    ActorSystem,
    AskTimeoutError,
    Backoff,
    Behavior,
    Behaviors,
    Message,
    SupervisorStrategy,
    TimerScheduler,
)
from tapio.actor import ActorContext
from tapio.testkit import ManualTime, ManualTimeLoop, TestProbe, TimeStalledError
from tapio.testkit.manual_time import terminate_system, within_real_time
from tapio.testkit.settings import IsolatedTapioSettings
from tests.failures import BoomError


class Tick(Message):
    label: str = "tick"


class Ping(Message):
    reply_to: ActorRef[Tick]


class Fail(Message):
    pass


def single_timer(after: timedelta, to: ActorRef[Tick]) -> Behavior[Tick]:
    def build(timers: TimerScheduler[Tick]) -> Behavior[Tick]:
        timers.start_single("t", Tick(), after)

        async def forward(message: Tick) -> Behavior[Tick]:
            to.tell(message)
            return Behaviors.same()

        return Behaviors.receive_message(forward)

    return Behaviors.with_timers(build)


def fixed_delay_timer(every: timedelta, to: ActorRef[Tick]) -> Behavior[Tick]:
    def build(timers: TimerScheduler[Tick]) -> Behavior[Tick]:
        timers.start_fixed_delay("t", Tick(), every)

        async def forward(message: Tick) -> Behavior[Tick]:
            to.tell(message)
            return Behaviors.same()

        return Behaviors.receive_message(forward)

    return Behaviors.with_timers(build)


def silent() -> Behavior[Ping]:
    async def ignore(message: Ping) -> Behavior[Ping]:
        return Behaviors.same()

    return Behaviors.receive_message(ignore)


def restarting(backoff: timedelta, to: ActorRef[Tick]) -> Behavior[Fail]:
    def setup(ctx: ActorContext[Fail]) -> Behavior[Fail]:
        to.tell(Tick(label="setup"))

        async def fail(message: Fail) -> Behavior[Fail]:
            raise BoomError("boom")

        return Behaviors.receive_message(fail)

    strategy = SupervisorStrategy.restart(
        backoff=Backoff(min_backoff=backoff, max_backoff=backoff, random_factor=0.0)
    )
    return Behaviors.supervise(Behaviors.setup(setup)).on_failure(
        strategy, on=BoomError
    )


async def test_a_test_that_asks_for_manual_time_runs_on_a_manual_time_loop(
    manual_time: ManualTime,
):
    assert isinstance(asyncio.get_running_loop(), ManualTimeLoop)


async def test_any_other_test_runs_on_an_ordinary_loop():
    assert not isinstance(asyncio.get_running_loop(), ManualTimeLoop)
    with pytest.raises(RuntimeError, match="pytest_asyncio_loop_factories"):
        ManualTime.of_running_loop()


async def test_the_clock_starts_at_zero_and_stands_still(
    manual_time: ManualTime, system: ActorSystem
):
    probe: TestProbe[Tick] = TestProbe(system, Tick)
    system.spawn(single_timer(timedelta(seconds=1), probe.ref), "timer")

    await probe.expect_no_message()

    assert manual_time.elapsed == timedelta(0)


async def test_a_timer_fires_once_its_delay_has_passed_and_not_before(
    manual_time: ManualTime, system: ActorSystem
):
    probe: TestProbe[Tick] = TestProbe(system, Tick)
    system.spawn(single_timer(timedelta(seconds=30), probe.ref), "timer")
    started = time.monotonic()

    await manual_time.advance(timedelta(seconds=29, milliseconds=999))
    await probe.expect_no_message()
    await manual_time.advance(timedelta(milliseconds=1))
    await probe.expect_message(Tick())

    assert manual_time.elapsed == timedelta(seconds=30)
    assert time.monotonic() - started < 5


async def test_advance_returns_once_what_fell_due_has_been_handled(
    manual_time: ManualTime, system: ActorSystem
):
    probe: TestProbe[Tick] = TestProbe(system, Tick)
    system.spawn(single_timer(timedelta(seconds=1), probe.ref), "timer")

    await manual_time.advance(timedelta(seconds=1))

    assert probe.pending == 1


async def test_a_periodic_timer_fires_once_per_interval(
    manual_time: ManualTime, system: ActorSystem
):
    probe: TestProbe[Tick] = TestProbe(system, Tick)
    system.spawn(fixed_delay_timer(timedelta(seconds=1), probe.ref), "timer")

    await manual_time.advance(timedelta(seconds=10))

    assert probe.pending == 10


async def test_an_ask_times_out_when_its_deadline_passes_in_virtual_time(
    manual_time: ManualTime, system: ActorSystem
):
    ref = system.spawn(silent(), "silent")
    asking = asyncio.create_task(
        ref.ask(lambda me: Ping(reply_to=me), expect=Tick, timeout=timedelta(seconds=5))
    )

    await manual_time.advance(timedelta(seconds=4))
    assert not asking.done()
    await manual_time.advance(timedelta(seconds=1))

    with pytest.raises(AskTimeoutError):
        await asking


async def test_an_ask_awaited_through_advance_until_times_out(
    manual_time: ManualTime, system: ActorSystem
):
    ref = system.spawn(silent(), "silent")

    with pytest.raises(AskTimeoutError):
        await manual_time.advance_until(
            ref.ask(lambda me: Ping(reply_to=me), expect=Tick),
            limit=timedelta(minutes=1),
        )

    assert manual_time.elapsed == system.settings.ask_timeout


async def test_advance_until_stops_the_clock_when_the_awaitable_is_done(
    manual_time: ManualTime,
):
    result = await manual_time.advance_until(
        asyncio.sleep(30, result="done"), limit=timedelta(minutes=1)
    )

    assert result == "done"
    assert manual_time.elapsed == timedelta(seconds=30)


async def test_advance_until_gives_up_at_its_limit(manual_time: ManualTime):
    with pytest.raises(TimeoutError, match="60s of virtual time"):
        await manual_time.advance_until(asyncio.sleep(120), limit=timedelta(minutes=1))

    assert manual_time.elapsed == timedelta(minutes=1)


async def test_an_awaitable_that_cancels_itself_is_not_a_timeout(
    manual_time: ManualTime,
):
    async def gives_up() -> None:
        raise asyncio.CancelledError

    with pytest.raises(asyncio.CancelledError):
        await manual_time.advance_until(gives_up(), limit=timedelta(minutes=1))


async def test_cancelling_advance_until_cancels_what_it_waits_for(
    manual_time: ManualTime,
):
    sleeping = asyncio.create_task(asyncio.sleep(3600))
    waiting = asyncio.create_task(
        manual_time.advance_until(sleeping, limit=timedelta(hours=2))
    )
    await asyncio.sleep(0)

    waiting.cancel()

    with pytest.raises(asyncio.CancelledError):
        await waiting
    with pytest.raises(asyncio.CancelledError):
        await sleeping
    assert manual_time.elapsed == timedelta(0)


async def test_terminate_system_lets_the_shutdown_deadline_pass(
    manual_time: ManualTime,
):
    shutdown_timeout = timedelta(seconds=10)
    system = ActorSystem(
        "wedged", IsolatedTapioSettings(shutdown_timeout=shutdown_timeout)
    )
    entered = asyncio.Event()

    async def wedge(message: Tick) -> Behavior[Tick]:
        entered.set()
        await asyncio.sleep(3600)
        return Behaviors.same()

    system.spawn(Behaviors.receive_message(wedge), "wedged").tell(Tick())
    await entered.wait()

    await terminate_system(system)

    assert system.is_terminating
    assert manual_time.elapsed == shutdown_timeout


async def test_a_restart_waits_out_its_backoff_in_virtual_time(
    manual_time: ManualTime, system: ActorSystem
):
    probe: TestProbe[Tick] = TestProbe(system, Tick)
    ref = system.spawn(restarting(timedelta(seconds=10), probe.ref), "worker")
    await probe.expect_message(Tick(label="setup"))

    ref.tell(Fail())
    await manual_time.advance(timedelta(seconds=9))
    await probe.expect_no_message()
    await manual_time.advance(timedelta(seconds=1))

    await probe.expect_message(Tick(label="setup"))


async def test_a_callback_scheduled_inside_the_window_runs_too(
    manual_time: ManualTime,
):
    loop = asyncio.get_running_loop()
    fired: list[tuple[str, float]] = []

    def first() -> None:
        fired.append(("first", loop.time()))
        loop.call_later(1, lambda: fired.append(("second", loop.time())))

    loop.call_later(1, first)
    await manual_time.advance(timedelta(seconds=2))

    assert fired == [("first", 1.0), ("second", 2.0)]


async def test_a_callback_due_exactly_at_the_target_runs_before_advance_returns(
    manual_time: ManualTime,
):
    loop = asyncio.get_running_loop()
    fired: list[float] = []
    loop.call_later(0.1, lambda: fired.append(loop.time()))

    await manual_time.advance(timedelta(milliseconds=100))

    assert fired == [pytest.approx(0.1)]


async def test_advancing_by_zero_moves_nothing(manual_time: ManualTime):
    await manual_time.advance(timedelta(0))

    assert manual_time.elapsed == timedelta(0)


async def test_time_does_not_go_back(manual_time: ManualTime):
    with pytest.raises(ValueError, match="negative"):
        await manual_time.advance(timedelta(seconds=-1))


async def test_one_advance_at_a_time(manual_time: ManualTime):
    loop = asyncio.get_running_loop()
    loop.call_later(1, lambda: None)
    first = asyncio.create_task(manual_time.advance(timedelta(seconds=1)))
    await asyncio.sleep(0)

    with pytest.raises(RuntimeError, match="already in progress"):
        await manual_time.advance(timedelta(seconds=1))
    await first


async def test_a_probe_deadline_passes_in_real_time(
    manual_time: ManualTime, system: ActorSystem
):
    probe: TestProbe[Tick] = TestProbe(system, Tick)

    with pytest.raises(AssertionError, match="got nothing"):
        await probe.receive(timedelta(milliseconds=50))

    assert manual_time.elapsed == timedelta(0)


async def test_cancelling_a_real_time_wait_is_not_a_timeout(manual_time: ManualTime):
    never: asyncio.Future[None] = asyncio.get_running_loop().create_future()
    waiting = asyncio.create_task(within_real_time(never, timedelta(seconds=30)))
    await asyncio.sleep(0)

    waiting.cancel()

    with pytest.raises(asyncio.CancelledError):
        await waiting
    assert never.cancelled()


async def test_io_wakes_an_idle_loop_while_virtual_time_stands_still(
    manual_time: ManualTime,
):
    loop = asyncio.get_running_loop()
    received: asyncio.Future[bytes] = loop.create_future()
    reader, writer = socket.socketpair()
    with reader, writer:
        reader.setblocking(False)
        loop.add_reader(reader, lambda: received.set_result(reader.recv(1)))
        loop.call_soon(writer.send, b"x")
        try:
            assert await received == b"x"
        finally:
            loop.remove_reader(reader)

    assert manual_time.elapsed == timedelta(0)


def test_a_loop_waiting_on_frozen_time_raises_instead_of_hanging():
    def factory() -> ManualTimeLoop:
        return ManualTimeLoop(stall_timeout=timedelta(milliseconds=20))

    with (
        asyncio.Runner(loop_factory=factory) as runner,
        pytest.raises(TimeStalledError, match=r"ManualTime\.advance"),
    ):
        runner.run(asyncio.sleep(1))


def test_the_stall_timeout_must_be_positive():
    with pytest.raises(ValueError, match="positive"):
        ManualTimeLoop(stall_timeout=timedelta(0))
