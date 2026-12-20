"""Tests for timers: an actor sending itself a message later.

What these tests are really about is ownership: a timer belongs to the cell
that scheduled it, so a tick can never reach a stopped actor or a later
incarnation. The tests that assert a tick does not come run on manual time,
so they can wait a virtual minute for it at no cost. The rest keep real time
where a slow handler or a blocked loop is the point.
"""

import asyncio
import logging
import time
from datetime import timedelta

import pytest

from tapio import (
    ActorSystem,
    Behavior,
    Behaviors,
    DeadLetter,
    DeadLetterReason,
    MailboxConfig,
    Message,
    MessageTypeError,
    OverflowStrategy,
    SupervisorStrategy,
    TimerScheduler,
)
from tapio.actor import ActorContext
from tapio.actor.cell import LocalActorRef
from tapio.testkit import ManualTime, assert_no_leaked_tasks
from tests.failures import BoomError, eventually


class Tick(Message):
    """What a timer sends."""

    label: str = "tick"


class Start(Message):
    """Ask the actor under test to schedule something."""

    key: str = "t"
    kind: str = "single"
    delay_ms: int = 5


class Fail(Message):
    """Ask the actor to blow up, so a restart can be observed."""


class Stop(Message):
    """Ask the actor to stop."""


Any_ = Tick | Start | Fail | Stop


def ticker(
    seen: list[str], *, strategy: SupervisorStrategy | None = None
) -> Behavior[Any_]:
    """An actor that schedules what it is told to and records what arrives."""

    def build(timers: TimerScheduler[Any_]) -> Behavior[Any_]:
        def setup(ctx: ActorContext[Any_]) -> Behavior[Any_]:
            seen.append("setup")

            async def on_message(message: Any_) -> Behavior[Any_]:
                match message:
                    case Start(key=key, kind=kind, delay_ms=ms):
                        every = timedelta(milliseconds=ms)
                        match kind:
                            case "single":
                                timers.start_single(key, Tick(label=key), every)
                            case "fixed_delay":
                                timers.start_fixed_delay(key, Tick(label=key), every)
                            case "fixed_rate":
                                timers.start_fixed_rate(key, Tick(label=key), every)
                    case Tick(label=label):
                        seen.append(f"tick {label}")
                    case Fail():
                        raise BoomError("boom")
                    case Stop():
                        return Behaviors.stopped()
                return Behaviors.same()

            return Behaviors.receive_message(on_message)

        return Behaviors.setup(setup)

    behavior: Behavior[Any_] = Behaviors.with_timers(build)
    if strategy is None:
        return behavior
    return Behaviors.supervise(behavior).on_failure(strategy, on=BoomError)


def scheduler_of(ref: object) -> TimerScheduler[Any_]:
    """The scheduler behind a ref, for the tests that assert on runtime state."""
    assert isinstance(ref, LocalActorRef)
    return ref.cell.timers


async def test_a_single_timer_fires_once(manual_time: ManualTime, system: ActorSystem):
    seen: list[str] = []
    ref = system.spawn(ticker(seen), name="ticker")

    ref.tell(Start(kind="single", delay_ms=5))
    await manual_time.advance(timedelta(milliseconds=5))
    assert seen.count("tick t") == 1
    await manual_time.advance(timedelta(minutes=1))

    assert seen.count("tick t") == 1
    assert not scheduler_of(ref).is_active("t")


async def test_a_repeating_timer_keeps_firing(system: ActorSystem):
    seen: list[str] = []
    ref = system.spawn(ticker(seen), name="ticker")

    ref.tell(Start(kind="fixed_delay", delay_ms=2))
    await eventually(lambda: seen.count("tick t") >= 3)

    assert scheduler_of(ref).is_active("t")


async def test_a_fixed_rate_timer_catches_up_after_a_stall(manual_time: ManualTime):
    """Missed ticks are sent, not skipped, which is what makes it a rate.

    The slow handler is the stall. The schedule keeps advancing while the
    actor is busy, so the ticks it missed go out afterwards.
    """
    seen: list[str] = []
    released = asyncio.Event()

    def build(timers: TimerScheduler[Tick | Start]) -> Behavior[Tick | Start]:
        async def on_message(message: Tick | Start) -> Behavior[Tick | Start]:
            if isinstance(message, Start):
                timers.start_fixed_rate(
                    "t", Tick(), timedelta(milliseconds=2), initial_delay=timedelta(0)
                )
                return Behaviors.same()
            seen.append("tick")
            if len(seen) == 1:
                # One slow message, long enough that several scheduled ticks
                # fall due while it runs.
                await asyncio.sleep(0.05)
                released.set()
            return Behaviors.same()

        return Behaviors.receive_message(on_message)

    async with ActorSystem("rate") as system:
        ref = system.spawn(Behaviors.with_timers(build), name="ticker")
        ref.tell(Start())
        await manual_time.advance(timedelta(milliseconds=50))
        assert released.is_set()
        # The ticks the stall cost were not dropped: they were queued while it
        # ran and arrive back to back once it is over. One every 2ms from 0 to
        # 50ms inclusive is 26.
        assert len(seen) == 26


async def test_a_timer_is_cancelled_by_key(
    manual_time: ManualTime, system: ActorSystem
):
    seen: list[str] = []
    ref = system.spawn(ticker(seen), name="ticker")
    ref.tell(Start(kind="fixed_delay", delay_ms=2))
    await manual_time.advance(timedelta(milliseconds=4))
    assert seen.count("tick t") == 2

    scheduler_of(ref).cancel("t")
    settled = len(seen)
    await manual_time.advance(timedelta(minutes=1))

    assert len(seen) == settled
    assert not scheduler_of(ref).is_active("t")


def test_cancelling_an_unknown_key_is_harmless(system: ActorSystem):
    ref = system.spawn(ticker([]), name="ticker")

    scheduler_of(ref).cancel("never-started")
    scheduler_of(ref).cancel_all()


async def test_starting_a_timer_under_a_live_key_replaces_it(
    manual_time: ManualTime, system: ActorSystem
):
    """Which is what makes "reset the idle timeout" one call rather than two."""
    seen: list[str] = []
    ref = system.spawn(ticker(seen), name="ticker")

    ref.tell(Start(key="t", kind="single", delay_ms=40))
    ref.tell(Start(key="t", kind="single", delay_ms=2))
    await manual_time.advance(timedelta(milliseconds=2))
    assert seen.count("tick t") == 1
    await manual_time.advance(timedelta(minutes=1))

    # The replaced timer never fired, so the second tick that a naive
    # implementation would deliver is absent.
    assert seen.count("tick t") == 1


async def test_a_restart_cancels_the_timers(
    manual_time: ManualTime, system: ActorSystem
):
    """The restart rule for timers, asserted here beside the feature.

    A tick scheduled by the incarnation that failed must not reach the one
    that replaced it. It was scheduled by state that no longer exists.
    """
    seen: list[str] = []
    ref = system.spawn(
        ticker(seen, strategy=SupervisorStrategy.restart()), name="ticker"
    )

    ref.tell(Start(key="t", kind="fixed_delay", delay_ms=40))
    await manual_time.advance(timedelta(0))
    assert scheduler_of(ref).is_active("t")

    ref.tell(Fail())
    await manual_time.advance(timedelta(0))
    assert seen.count("setup") == 2

    assert scheduler_of(ref).keys == ()
    # And it stays that way: the cancelled timer does not fire into the new
    # incarnation once its original delay elapses.
    await manual_time.advance(timedelta(minutes=1))
    assert "tick t" not in seen


async def test_a_tick_queued_before_a_restart_does_not_reach_the_new_incarnation(
    system: ActorSystem,
):
    seen: list[str] = []
    incarnations: list[int] = []
    gate, blocked = asyncio.Event(), asyncio.Event()

    def build(timers: TimerScheduler[Any_]) -> Behavior[Any_]:
        incarnation = len(incarnations) + 1
        incarnations.append(incarnation)

        async def on_message(message: Any_) -> Behavior[Any_]:
            match message:
                case Start(key=key):
                    # The tick fires while this handler is still running, so it
                    # queues behind the `Fail` already on the mailbox.
                    timers.start_single(key, Tick(label=key), timedelta(0))
                    blocked.set()
                    await gate.wait()
                case Tick(label=label):
                    seen.append(f"tick {label} in {incarnation}")
                case Fail():
                    raise BoomError("boom")
                case Stop():
                    seen.append(f"stop in {incarnation}")
            return Behaviors.same()

        return Behaviors.receive_message(on_message)

    ref = system.spawn(
        Behaviors.supervise(Behaviors.with_timers(build)).on_failure(
            SupervisorStrategy.restart(), on=BoomError
        ),
        name="ticker",
    )
    ref.tell(Start(key="old"))
    ref.tell(Fail())
    await blocked.wait()
    # A single timer gives up its key once it has fired.
    await eventually(lambda: not scheduler_of(ref).is_active("old"))
    gate.set()

    # `Stop` is behind the tick, so the tick has been handled or dropped by the
    # time it is seen.
    ref.tell(Stop())
    await eventually(lambda: "stop in 2" in seen)
    assert seen == ["stop in 2"]

    # The new incarnation's own timers still arrive.
    gate.clear()
    blocked.clear()
    ref.tell(Start(key="new"))
    await blocked.wait()
    gate.set()
    await eventually(lambda: "tick new in 2" in seen)


async def test_stopping_cancels_the_timers(system: ActorSystem):
    """Cancelled in the termination sequence, like every other cell-owned task."""
    seen: list[str] = []

    with assert_no_leaked_tasks():
        ref = system.spawn(ticker(seen), name="ticker")
        ref.tell(Start(kind="fixed_delay", delay_ms=2))
        await eventually(lambda: seen.count("tick t") >= 1)
        ref.tell(Stop())
        await eventually(lambda: not scheduler_of(ref).keys)


async def test_a_tick_that_does_not_fit_dead_letters(
    manual_time: ManualTime, system: ActorSystem
):
    """A tick is an ordinary message, so it meets the mailbox like one.

    There is no sender to raise `MailboxFullError` into, the same situation a
    send from another thread is in. So a tick arriving at a full `FAIL`
    mailbox becomes a dead letter rather than an exception in a task nobody is
    watching. A fixed-rate timer against a slow handler produces that on
    purpose.
    """
    letters: list[DeadLetter] = []
    system.dead_letters.subscribe(letters.append)
    started = asyncio.Event()

    def build(timers: TimerScheduler[Tick]) -> Behavior[Tick]:
        async def on_message(message: Tick) -> Behavior[Tick]:
            started.set()
            await asyncio.sleep(0.05)
            return Behaviors.same()

        timers.start_fixed_rate(
            "t", Tick(), timedelta(milliseconds=1), initial_delay=timedelta(0)
        )
        return Behaviors.receive_message(on_message)

    system.spawn(
        Behaviors.with_timers(build),
        name="slow",
        mailbox=MailboxConfig(capacity=1, on_overflow=OverflowStrategy.FAIL),
    )

    await manual_time.advance(timedelta(milliseconds=5))
    assert started.is_set()
    assert any(isinstance(x.message, Tick) for x in letters)

    shed = next(x for x in letters if isinstance(x.message, Tick))
    assert shed.reason == DeadLetterReason.MAILBOX_FULL


def test_a_timer_message_is_checked_when_it_is_scheduled(system: ActorSystem):
    """In the handler that scheduled it, not in a task with nobody watching."""
    scheduled: list[TimerScheduler[Tick]] = []

    def build(timers: TimerScheduler[Tick]) -> Behavior[Tick]:
        scheduled.append(timers)

        async def on_message(message: Tick) -> Behavior[Tick]:
            return Behaviors.same()

        return Behaviors.receive_message(on_message)

    system.spawn(Behaviors.with_timers(build), name="ticker")

    with pytest.raises(MessageTypeError):
        scheduled[0].start_single("t", Stop(), timedelta(milliseconds=1))  # type: ignore[arg-type]

    # And nothing was scheduled, so the rejected message left no task behind.
    assert scheduled[0].keys == ()


def test_a_negative_duration_is_refused(system: ActorSystem):
    scheduled: list[TimerScheduler[Tick]] = []

    def build(timers: TimerScheduler[Tick]) -> Behavior[Tick]:
        scheduled.append(timers)

        async def on_message(message: Tick) -> Behavior[Tick]:
            return Behaviors.same()

        return Behaviors.receive_message(on_message)

    system.spawn(Behaviors.with_timers(build), name="ticker")

    with pytest.raises(ValueError, match="cannot be negative"):
        scheduled[0].start_single("t", Tick(), timedelta(milliseconds=-1))


def test_a_repeating_timer_refuses_a_zero_interval(system: ActorSystem):
    # A fixed-rate timer with no gap never reaches its own await: the next
    # tick is always already due, so the loop spins and no other actor on the
    # system ever runs again. It is refused where it is scheduled instead.
    scheduled: list[TimerScheduler[Tick]] = []

    def build(timers: TimerScheduler[Tick]) -> Behavior[Tick]:
        scheduled.append(timers)

        async def on_message(message: Tick) -> Behavior[Tick]:
            return Behaviors.same()

        return Behaviors.receive_message(on_message)

    system.spawn(Behaviors.with_timers(build), name="ticker")
    timers = scheduled[0]

    with pytest.raises(ValueError, match="greater than zero"):
        timers.start_fixed_rate("rate", Tick(), timedelta(0))
    with pytest.raises(ValueError, match="greater than zero"):
        timers.start_fixed_delay("delay", Tick(), timedelta(0))

    # Refused before anything was started, so no task was left behind.
    assert timers.keys == ()


async def test_a_repeating_timer_still_takes_a_zero_initial_delay(
    system: ActorSystem,
):
    # Only the gap between sends has to be positive. Sending the first one at
    # once is ordinary, and the cluster daemon's join retry depends on it.
    ticks: list[Tick] = []

    def build(timers: TimerScheduler[Tick]) -> Behavior[Tick]:
        timers.start_fixed_delay(
            "t", Tick(), timedelta(seconds=30), initial_delay=timedelta(0)
        )

        async def on_message(message: Tick) -> Behavior[Tick]:
            ticks.append(message)
            return Behaviors.same()

        return Behaviors.receive_message(on_message)

    system.spawn(Behaviors.with_timers(build), name="ticker")

    await eventually(lambda: len(ticks) == 1)


async def test_a_fixed_rate_timer_caps_the_burst_after_a_long_stall(caplog):
    """A stall of thousands of intervals does not become thousands of ticks.

    The stall here blocks the loop rather than awaiting, which is what a
    suspended process or a long pause looks like from the timer's side: it
    gets no turn at all, then wakes up far behind the schedule.
    """
    seen: list[str] = []
    released = asyncio.Event()

    def build(timers: TimerScheduler[Tick | Start]) -> Behavior[Tick | Start]:
        async def on_message(message: Tick | Start) -> Behavior[Tick | Start]:
            if isinstance(message, Start):
                timers.start_fixed_rate(
                    "t", Tick(), timedelta(milliseconds=1), initial_delay=timedelta(0)
                )
                return Behaviors.same()
            seen.append("tick")
            if len(seen) == 1:
                # Synchronous on purpose, and after the timer is already
                # running: nothing else on this loop gets a turn, so the timer
                # wakes up about two hundred intervals behind its schedule.
                time.sleep(0.2)  # noqa: ASYNC251 - blocking the loop is the point
                released.set()
            return Behaviors.same()

        return Behaviors.receive_message(on_message)

    with caplog.at_level(logging.WARNING, logger="tapio.runtime"):
        async with ActorSystem("capped") as system:
            ref = system.spawn(Behaviors.with_timers(build), name="ticker")
            ref.tell(Start())
            await released.wait()
            await asyncio.sleep(0.02)
            scheduler_of(ref).cancel("t")

    # The capped burst plus the ordinary 1ms ticks of the 20ms that followed.
    # Uncapped this was every missed interval, so about two hundred.
    assert len(seen) < 60
    assert "fell" in caplog.text
    assert "ticks behind and dropped them" in caplog.text


class Other(Message):
    """A message the actors below do not declare."""


async def test_a_timer_started_in_the_factory_is_type_checked(
    manual_time: ManualTime,
):
    seen: list[Tick] = []

    async def record(message: Tick) -> Behavior[Tick]:
        seen.append(message)
        return Behaviors.same()

    def with_timers(timers: TimerScheduler[Tick]) -> Behavior[Tick]:
        timers.start_single("boom", Other(), timedelta(milliseconds=10))  # type: ignore[arg-type]
        return Behaviors.receive_message(record, msg_type=Tick)

    with assert_no_leaked_tasks():
        async with ActorSystem("t") as system:
            # The type is known only once the factory returns, so the timer is
            # checked then, and the spawn that ran the factory reports it.
            with pytest.raises(MessageTypeError, match="deferred construction"):
                system.spawn(Behaviors.with_timers(with_timers), name="timed")

            await manual_time.advance(timedelta(minutes=1))
            assert seen == []


async def test_a_timer_of_the_declared_type_started_in_the_factory_fires():
    seen: list[str] = []

    async def record(message: Tick) -> Behavior[Tick]:
        seen.append(message.label)
        return Behaviors.same()

    def with_timers(timers: TimerScheduler[Tick]) -> Behavior[Tick]:
        timers.start_single("kick", Tick(label="kick"), timedelta(milliseconds=5))
        return Behaviors.receive_message(record, msg_type=Tick)

    async with ActorSystem("t") as system:
        system.spawn(Behaviors.with_timers(with_timers), name="timed")

        await eventually(lambda: seen == ["kick"])
