"""Tests for supervision: what a restart does, and what escalation costs.

Two parts of the restart behaviour are asserted elsewhere, next to the feature
they belong to: timers are cancelled in `test_timers.py`, and the stash is
cleared in `test_stash.py`.
"""

import asyncio
import logging
from datetime import timedelta
from typing import Any

import pytest

from tapio import ActorSystem, Behavior, Behaviors
from tapio.actor import (
    ActorContext,
    ActorPath,
    ActorRef,
    Backoff,
    Decision,
    Signal,
    SupervisorStrategy,
    Terminated,
)
from tapio.actor.timers import TimerScheduler
from tapio.errors import BehaviorTypeError
from tapio.remote.address import Address
from tapio.testkit import (
    IsolatedTapioSettings,
    ManualTime,
    assert_no_leaked_tasks,
)
from tapio.testkit.manual_time import terminate_system
from tests.failures import (
    BoomError,
    Job,
    OtherError,
    eventually,
    recording,
)
from tests.internals import cell_of
from tests.messages import Ping

RESTART = SupervisorStrategy.restart()

PEER = Address(system="test", host="127.0.0.1", port=2551)

MIN_BACKOFF = timedelta(seconds=1)
"""The first wait the layered backoff test expects, named so it can assert it."""

MAX_BACKOFF = timedelta(seconds=10)
"""That test's ceiling, which is where a shared restart count would head."""


def stoppable() -> Behavior[Job]:
    """An actor that stops at its first message."""

    async def on_message(message: Job) -> Behavior[Job]:
        return Behaviors.stopped()

    return Behaviors.receive_message(on_message)


class _RefOn(ActorRef[Any]):
    """A ref to a path on a chosen node, with nothing behind it."""

    def __init__(self, address: Address, path: ActorPath) -> None:
        super().__init__(path)
        self._address = address

    @property
    def address(self) -> Address:
        return self._address


async def test_an_unsupervised_failure_stops_the_actor(system: ActorSystem):
    seen: list[str] = []

    actor = system.spawn(recording(seen), name="worker")
    actor.tell(Job(fail=True))
    actor.tell(Job(item=1))
    await eventually(lambda: "PostStop" in seen)

    # Stop is the default because an actor that failed for a reason nobody
    # anticipated is in a state nobody described.
    assert seen == ["setup", "PostStop"]


async def test_resume_keeps_the_actor_and_its_state(system: ActorSystem):
    seen: list[str] = []

    actor = system.spawn(
        recording(seen, strategy=SupervisorStrategy.resume()), name="worker"
    )
    actor.tell(Job(fail=True))
    actor.tell(Job(item=1))
    await eventually(lambda: "job 1" in seen)

    # No second setup. The same incarnation carried on with the message after
    # the one that failed.
    assert seen == ["setup", "job 1"]


async def test_restart_preserves_the_mailbox_and_drops_the_failed_message(
    system: ActorSystem,
):
    seen: list[str] = []

    actor = system.spawn(recording(seen, strategy=RESTART), name="worker")
    actor.tell(Job(fail=True))
    actor.tell(Job(item=1))
    actor.tell(Job(item=2))
    await eventually(lambda: "job 2" in seen)

    # Both lanes survive the restart, so the two messages queued behind the
    # failure are still there afterwards. The one that failed is not.
    assert seen == ["setup", "PreRestart", "setup", "job 1", "job 2"]


async def test_restart_re_evaluates_the_original_behavior(system: ActorSystem):
    seen: list[str] = []

    async def switched(message: Job) -> Behavior[Job]:
        raise AssertionError("the switched-to behavior should not survive a restart")

    async def on_message(ctx: ActorContext[Job], message: Job) -> Behavior[Job]:
        if message.fail:
            raise BoomError("boom")
        seen.append(f"job {message.item}")
        return Behaviors.receive_message(switched, msg_type=Job)

    def build(ctx: ActorContext[Job]) -> Behavior[Job]:
        seen.append("setup")
        return Behaviors.receive(on_message)

    actor = system.spawn(
        Behaviors.supervise(Behaviors.setup(build)).on_failure(RESTART),
        name="worker",
    )
    actor.tell(Job(item=1))  # switches to the behavior that must not come back
    actor.tell(Job(fail=True))
    actor.tell(Job(item=2))
    await eventually(lambda: "job 2" in seen)

    # A cell keeps the behavior it was spawned with, not the one it has now.
    # An actor that switched several times still restarts to its original.
    assert seen == ["setup", "job 1", "setup", "job 2"]


async def test_restart_stops_children_and_respawns_the_ones_setup_made(
    system: ActorSystem,
):
    seen: list[str] = []
    children: list[ActorRef[Job]] = []

    def spawn_child(ctx: ActorContext[Job]) -> None:
        children.append(ctx.spawn(recording([]), name="child"))

    actor = system.spawn(
        recording(seen, strategy=RESTART, on_setup=spawn_child), name="parent"
    )
    actor.tell(Job(fail=True))
    await eventually(lambda: len(children) == 2)

    # Same name, new incarnation. The old child was stopped, and the setup
    # running again made a new one. A child spawned from a message handler
    # would just be gone, which is the part that surprises people.
    assert children[0].path.name == children[1].path.name == "child"
    assert children[0].path.uid != children[1].path.uid


async def test_a_restart_does_not_tell_the_new_incarnation_about_old_children(
    system: ActorSystem,
):
    seen: list[str] = []
    children: list[ActorRef[Job]] = []

    def spawn_and_watch(ctx: ActorContext[Job]) -> None:
        child = ctx.spawn(recording([]), name="child")
        ctx.watch(child)
        children.append(child)

    actor = system.spawn(
        recording(seen, strategy=RESTART, on_setup=spawn_and_watch), name="parent"
    )
    actor.tell(Job(fail=True))
    actor.tell(Job(item=1))
    await eventually(lambda: "job 1" in seen)

    # The system lane drains first, so a `Terminated` for the child the restart
    # stopped would be in front of "job 1". The new incarnation never watched
    # that child, and its own setup has already replaced it.
    assert seen == ["setup", "PreRestart", "setup", "job 1"]

    # The new incarnation's own watch still works.
    children[1].tell(Job(item=-1))
    await eventually(lambda: "Terminated" in seen)


async def test_children_that_fail_together_cost_the_parent_one_restart(
    system: ActorSystem, caplog: pytest.LogCaptureFixture
):
    seen: list[str] = []
    children: list[ActorRef[Job]] = []

    def spawn_two(ctx: ActorContext[Job]) -> None:
        for name, error in (("first", BoomError), ("second", OtherError)):
            child = recording([], strategy=SupervisorStrategy.escalate(), error=error)
            children.append(ctx.spawn(child, name=name))

    once = SupervisorStrategy.restart(max_restarts=1, window=timedelta(seconds=30))
    actor = system.spawn(
        recording(seen, strategy=once, on_setup=spawn_two), name="parent"
    )
    with caplog.at_level(logging.WARNING, logger="tapio.actor"):
        for child in list(children):
            child.tell(Job(fail=True))
        await eventually(lambda: len(children) == 4)
        actor.tell(Job(item=1))
        await eventually(lambda: "job 1" in seen)

    assert seen == ["setup", "PreRestart", "setup", "job 1"]
    # Dropped as a decision, not as information.
    assert "/parent/second" in caplog.text
    assert "OtherError" in caplog.text


async def test_a_child_that_fails_while_the_restart_stops_it_costs_nothing(
    system: ActorSystem,
):
    seen: list[str] = []
    children: list[ActorRef[Job]] = []

    def build(ctx: ActorContext[Job]) -> Behavior[Job]:
        seen.append("setup")
        child = recording([], strategy=SupervisorStrategy.escalate())
        children.append(ctx.spawn(child, name="child"))

        async def on_message(message: Job) -> Behavior[Job]:
            if message.fail:
                raise BoomError("boom")
            seen.append(f"job {message.item}")
            return Behaviors.same()

        async def on_signal(ctx: ActorContext[Job], signal: Signal) -> Behavior[Job]:
            seen.append(type(signal).__name__)
            # The child gets its turn before the stop that follows this hook.
            children[0].tell(Job(fail=True))
            return Behaviors.same()

        return Behaviors.receive_message(on_message, on_signal=on_signal)

    actor = system.spawn(
        Behaviors.supervise(Behaviors.setup(build)).on_failure(RESTART), name="parent"
    )
    actor.tell(Job(fail=True))
    actor.tell(Job(item=1))
    await eventually(lambda: "job 1" in seen)

    assert seen == ["setup", "PreRestart", "setup", "job 1"]


async def test_a_restart_drops_only_the_queued_deaths_of_its_children(
    system: ActorSystem,
):
    seen: list[str] = []
    dead: list[str] = []
    children: list[ActorRef[Job]] = []
    other = system.spawn(recording([]), name="other")

    def build(ctx: ActorContext[Job]) -> Behavior[Job]:
        seen.append("setup")
        child = ctx.spawn(recording([]), name="child")
        ctx.watch(child)
        children.append(child)

        async def on_message(ctx: ActorContext[Job], message: Job) -> Behavior[Job]:
            if message.fail:
                # Both deaths are queued before this handler fails.
                ctx.watch(other)
                for ref in (children[0], other):
                    ref.tell(Job(item=-1))
                await eventually(
                    lambda: (
                        not (cell_of(children[0]).is_alive or cell_of(other).is_alive)
                    )
                )
                raise BoomError("boom")
            seen.append(f"job {message.item}")
            return Behaviors.same()

        async def on_signal(ctx: ActorContext[Job], signal: Signal) -> Behavior[Job]:
            if isinstance(signal, Terminated):
                dead.append(signal.ref.path.name)
            return Behaviors.same()

        return Behaviors.receive(on_message, on_signal=on_signal)

    actor = system.spawn(
        Behaviors.supervise(Behaviors.setup(build)).on_failure(RESTART), name="parent"
    )
    actor.tell(Job(fail=True))
    actor.tell(Job(item=1))
    await eventually(lambda: "job 1" in seen)

    # A watch on an actor that is not a child belongs to the actor, so it
    # outlives the restart and its signal does too.
    assert seen == ["setup", "setup", "job 1"]
    assert dead == ["other"]


async def test_a_restart_keeps_the_death_of_a_peers_actor_at_a_childs_path(
    system: ActorSystem,
):
    dead: list[Address] = []

    async def on_message(ctx: ActorContext[Job], message: Job) -> Behavior[Job]:
        if message.fail:
            path = ctx.path.child("child")
            for address in (system.address, PEER):
                cell_of(ctx.self_ref).notify_terminated(_RefOn(address, path))
            raise BoomError("boom")
        return Behaviors.same()

    async def on_signal(ctx: ActorContext[Job], signal: Signal) -> Behavior[Job]:
        if isinstance(signal, Terminated):
            dead.append(signal.ref.address)
        return Behaviors.same()

    actor = system.spawn(
        Behaviors.supervise(
            Behaviors.receive(on_message, on_signal=on_signal)
        ).on_failure(RESTART),
        name="parent",
    )
    actor.tell(Job(fail=True))
    await eventually(lambda: dead == [PEER])


async def test_restart_tells_watchers_nothing(system: ActorSystem):
    seen: list[str] = []
    watcher_saw: list[str] = []

    actor = system.spawn(recording(seen, strategy=RESTART), name="worker")

    async def on_signal(ctx: ActorContext[Job], signal: Signal) -> Behavior[Job]:
        watcher_saw.append(type(signal).__name__)
        return Behaviors.same()

    async def watch_it(ctx: ActorContext[Job], message: Job) -> Behavior[Job]:
        ctx.watch(actor)
        return Behaviors.same()

    watcher = system.spawn(
        Behaviors.receive(watch_it, on_signal=on_signal), name="watcher"
    )
    watcher.tell(Job())
    actor.tell(Job(fail=True))
    actor.tell(Job(item=1))
    await eventually(lambda: "job 1" in seen)

    # The ref, path and uid are unchanged, and only the incarnation is new. A
    # watcher has no reason to hear about that.
    assert watcher_saw == []

    # A real stop still fires, so the silence above is about restarts and not
    # about a watch that was never registered.
    actor.tell(Job(item=-1))
    await eventually(lambda: watcher_saw == ["Terminated"])


async def test_a_sibling_of_a_failed_child_keeps_running(system: ActorSystem):
    healthy_seen: list[str] = []
    doomed: list[ActorRef[Job]] = []
    healthy: list[ActorRef[Job]] = []

    def spawn_both(ctx: ActorContext[Job]) -> None:
        doomed.append(ctx.spawn(recording([]), name="doomed"))
        healthy.append(ctx.spawn(recording(healthy_seen), name="healthy"))

    system.spawn(recording([], on_setup=spawn_both), name="parent")
    doomed[0].tell(Job(fail=True))
    healthy[0].tell(Job(item=1))
    await eventually(lambda: "job 1" in healthy_seen)

    # Supervision is the inverse of a task group. One child failing must leave
    # its siblings untouched, which is why the runtime has no TaskGroup.
    healthy[0].tell(Job(item=2))
    await eventually(lambda: "job 2" in healthy_seen)


async def test_the_restart_window_is_exhausted_and_the_actor_stops(
    system: ActorSystem,
):
    seen: list[str] = []
    strategy = SupervisorStrategy.restart(max_restarts=2, window=timedelta(seconds=10))

    actor = system.spawn(recording(seen, strategy=strategy), name="worker")
    for _ in range(3):
        actor.tell(Job(fail=True))
    await eventually(lambda: "PostStop" in seen)

    # Two restarts are allowed, so a third failure inside the window says the
    # fault is not transient after all.
    assert seen.count("setup") == 3
    assert seen[-1] == "PostStop"


async def test_restarts_outside_the_window_do_not_count(
    manual_time: ManualTime, system: ActorSystem
):
    seen: list[str] = []
    strategy = SupervisorStrategy.restart(max_restarts=1, window=timedelta(minutes=1))

    actor = system.spawn(recording(seen, strategy=strategy), name="worker")
    actor.tell(Job(fail=True))
    await eventually(lambda: seen.count("setup") == 2)
    await manual_time.advance(timedelta(hours=1))
    actor.tell(Job(fail=True))
    await eventually(lambda: seen.count("setup") == 3)

    # The window measures a rate, not a total. Two failures an hour apart are
    # not the same as two in a row.
    assert "PostStop" not in seen


async def test_messages_arriving_during_backoff_are_buffered_not_dropped(
    manual_time: ManualTime, system: ActorSystem
):
    seen: list[str] = []
    backoff = timedelta(seconds=10)
    strategy = SupervisorStrategy.restart(
        backoff=Backoff(min_backoff=backoff, max_backoff=backoff, random_factor=0.0)
    )

    actor = system.spawn(recording(seen, strategy=strategy), name="worker")
    actor.tell(Job(fail=True))
    await eventually(lambda: "PreRestart" in seen)

    # The actor is absent, not dead. `tell` stays total and the mailbox keeps
    # filling, which is the memory risk the docs warn about for unbounded
    # mailboxes.
    actor.tell(Job(item=1))
    actor.tell(Job(item=2))
    await manual_time.advance(backoff - timedelta(milliseconds=1))
    assert seen == ["setup", "PreRestart"]

    await manual_time.advance(timedelta(milliseconds=1))
    assert seen == ["setup", "PreRestart", "setup", "job 1", "job 2"]


async def test_a_stop_during_backoff_is_not_waited_out(manual_time: ManualTime):
    shutdown_timeout = timedelta(seconds=2)
    settings = IsolatedTapioSettings(shutdown_timeout=shutdown_timeout)
    seen: list[str] = []
    backoff_window = timedelta(seconds=30)
    strategy = SupervisorStrategy.restart(
        backoff=Backoff(
            min_backoff=backoff_window,
            max_backoff=backoff_window,
            random_factor=0.0,
        )
    )

    with assert_no_leaked_tasks():
        system = ActorSystem("backing-off", settings)
        actor = system.spawn(recording(seen, strategy=strategy), name="worker")
        actor.tell(Job(fail=True))
        await eventually(lambda: "PreRestart" in seen)

        terminating = asyncio.create_task(system.terminate())
        await manual_time.advance(timedelta(0))
        assert terminating.done()
        await terminating

    # A backing-off actor still reads its system lane, so shutdown does not
    # wait out a window it has no interest in. It takes no virtual time at
    # all: neither the backoff nor the shutdown deadline had to pass.
    # `PreRestart` was the failed incarnation's last signal. A `PostStop` after
    # it would release the same resources a second time.
    assert seen == ["setup", "PreRestart"]


async def test_a_death_during_backoff_reaches_the_next_incarnation(
    manual_time: ManualTime, system: ActorSystem
):
    window = timedelta(seconds=10)
    strategy = SupervisorStrategy.restart(
        backoff=Backoff(min_backoff=window, max_backoff=window, random_factor=0.0)
    )
    watched = system.spawn(stoppable(), "watched")
    seen: list[str] = []

    def build(ctx: ActorContext[Job]) -> Behavior[Job]:
        if not seen:
            # Only once. A watch made again after the death would be told
            # about it anyway, and hide a signal lost during the backoff.
            ctx.watch(watched)
        seen.append("setup")

        async def on_message(message: Job) -> Behavior[Job]:
            raise BoomError("restart")

        async def on_signal(ctx: ActorContext[Job], signal: Signal) -> Behavior[Job]:
            seen.append(type(signal).__name__)
            return Behaviors.same()

        return Behaviors.receive_message(on_message, on_signal=on_signal)

    actor = system.spawn(
        Behaviors.supervise(Behaviors.setup(build)).on_failure(strategy), "worker"
    )
    actor.tell(Job())
    await eventually(lambda: seen == ["setup", "PreRestart"])

    watched.tell(Job())
    await eventually(lambda: system.refs.lookup(watched.path) is None)
    assert seen == ["setup", "PreRestart"]

    await manual_time.advance(window)
    assert seen == ["setup", "PreRestart", "setup", "Terminated"]


async def test_only_the_declared_exceptions_are_governed(system: ActorSystem):
    seen: list[str] = []

    actor = system.spawn(
        recording(seen, strategy=RESTART, on=BoomError, error=OtherError), name="worker"
    )
    actor.tell(Job(fail=True))
    await eventually(lambda: "PostStop" in seen)

    # A failure matching no wrapper falls through to stop, which is what an
    # unsupervised actor already does.
    assert seen == ["setup", "PostStop"]


async def test_the_outermost_wrapper_is_consulted_first(system: ActorSystem):
    seen: list[str] = []

    def build(ctx: ActorContext[Job]) -> Behavior[Job]:
        seen.append("setup")

        async def on_message(message: Job) -> Behavior[Job]:
            raise BoomError("boom")

        return Behaviors.receive_message(on_message)

    inner = Behaviors.supervise(Behaviors.setup(build)).on_failure(
        SupervisorStrategy.stop(), on=BoomError
    )
    outer = Behaviors.supervise(inner).on_failure(RESTART, on=BoomError)

    actor = system.spawn(outer, name="worker")
    actor.tell(Job(fail=True))
    await eventually(lambda: seen.count("setup") == 2)


async def test_supervision_survives_a_behavior_change(system: ActorSystem):
    seen: list[str] = []

    async def second(message: Job) -> Behavior[Job]:
        raise BoomError("boom")

    async def first(message: Job) -> Behavior[Job]:
        seen.append("switched")
        return Behaviors.receive_message(second, msg_type=Job)

    def build(ctx: ActorContext[Job]) -> Behavior[Job]:
        seen.append("setup")
        return Behaviors.receive_message(first)

    actor = system.spawn(
        Behaviors.supervise(Behaviors.setup(build)).on_failure(RESTART),
        name="worker",
    )
    actor.tell(Job())
    actor.tell(Job(fail=True))
    await eventually(lambda: seen.count("setup") == 2)

    # Supervision belongs to the actor, not to the behavior it happens to
    # hold, so returning an unwrapped behavior does not drop the strategy.
    assert seen == ["setup", "switched", "setup"]


async def test_escalation_makes_the_failure_the_parents_own(system: ActorSystem):
    parent_seen: list[str] = []
    child_seen: list[str] = []
    children: list[ActorRef[Job]] = []

    def spawn_child(ctx: ActorContext[Job]) -> None:
        children.append(
            ctx.spawn(
                recording(child_seen, strategy=SupervisorStrategy.escalate()),
                name="child",
            )
        )

    system.spawn(
        recording(parent_seen, strategy=RESTART, on_setup=spawn_child), name="parent"
    )
    children[0].tell(Job(fail=True))
    await eventually(lambda: len(children) == 2)

    # The child stops, the parent takes the failure as its own, and its own
    # decision rebuilds the subtree.
    assert child_seen.count("PostStop") == 1
    assert parent_seen == ["setup", "PreRestart", "setup"]


async def test_escalation_to_the_guardian_terminates_the_system():
    seen: list[str] = []

    with assert_no_leaked_tasks():
        system = ActorSystem("escalating")
        actor = system.spawn(
            recording(seen, strategy=SupervisorStrategy.escalate()), name="worker"
        )
        actor.tell(Job(fail=True))

        with pytest.raises(BoomError, match="boom") as failure:
            await system.when_terminated()

    # Nobody took responsibility, so the system came down and said why. The
    # chain is a note on the exception rather than a wrapper, so the reader
    # gets the original traceback.
    assert system.is_terminating
    notes = getattr(failure.value, "__notes__", [])
    assert any("escalated from" in note for note in notes)
    assert any("escalated to" in note and "/user" in note for note in notes)


async def test_a_guardian_failure_is_reported_once_however_long_you_wait():
    with assert_no_leaked_tasks():
        system = ActorSystem("escalating-twice")
        actor = system.spawn(
            recording([], strategy=SupervisorStrategy.escalate()), name="worker"
        )
        actor.tell(Job(fail=True))

        with pytest.raises(BoomError):
            await system.when_terminated()
        with pytest.raises(BoomError):
            await system.when_terminated()


async def test_a_clean_shutdown_raises_nothing(system: ActorSystem):
    system.spawn(recording([]), name="worker")

    await system.terminate()
    await system.when_terminated()


def test_backoff_doubles_up_to_its_ceiling():
    backoff = Backoff(
        min_backoff=timedelta(seconds=1),
        max_backoff=timedelta(seconds=4),
        random_factor=0.0,
    )

    schedule = [backoff.delay(n, jitter=0.0) for n in range(1, 6)]

    assert schedule == [1.0, 2.0, 4.0, 4.0, 4.0]


def test_backoff_jitter_only_ever_lengthens_the_wait():
    backoff = Backoff(
        min_backoff=timedelta(seconds=1),
        max_backoff=timedelta(seconds=1),
        random_factor=0.5,
    )

    # Jitter matters when a shared dependency fails. Without it, every actor
    # that noticed at the same moment retries at the same moment, over and
    # over.
    assert backoff.delay(1, jitter=0.0) == 1.0
    assert backoff.delay(1, jitter=1.0) == 1.5


@pytest.mark.parametrize(
    ("kwargs", "match"),
    [
        ({"min_backoff": timedelta(seconds=-1)}, "must not be negative"),
        ({"max_backoff": timedelta(seconds=0)}, "at least min_backoff"),
        ({"random_factor": 2.0}, r"must be in \[0, 1\]"),
    ],
)
def test_a_backoff_that_could_not_work_is_refused(kwargs, match):
    defaults = {
        "min_backoff": timedelta(seconds=1),
        "max_backoff": timedelta(seconds=1),
    }

    with pytest.raises(ValueError, match=match):
        Backoff(**{**defaults, **kwargs})


def test_restart_limits_belong_to_restart_alone():
    with pytest.raises(ValueError, match="restart limits do not apply"):
        SupervisorStrategy(Decision.RESUME, max_restarts=3)

    with pytest.raises(ValueError, match="max_restarts must be at least 1"):
        SupervisorStrategy.restart(max_restarts=0)


def test_a_strategy_reads_back_as_the_call_that_made_it():
    assert repr(SupervisorStrategy.stop()) == "SupervisorStrategy.stop()"
    assert "max_restarts=2" in repr(SupervisorStrategy.restart(max_restarts=2))


async def test_a_restart_whose_behavior_cannot_be_rebuilt_stops_the_actor(
    system: ActorSystem,
):
    # The restart runs the factory again, so a factory that worked once and
    # fails the second time leaves nothing to restart into. Failing the same
    # way forever is a loop, and stopping is the honest end of it.
    builds: list[int] = []

    def build(ctx: ActorContext[Job]) -> Behavior[Job]:
        builds.append(len(builds))
        if len(builds) > 1:
            raise OtherError("the factory cannot build this twice")

        async def on_message(message: Job) -> Behavior[Job]:
            raise BoomError("boom")

        return Behaviors.receive_message(on_message)

    ref = system.spawn(
        Behaviors.supervise(Behaviors.setup(build)).on_failure(RESTART, on=BoomError),
        name="fragile",
    )
    ref.tell(Job(item=1))

    # Built twice: once at spawn and once for the restart that then failed.
    await eventually(lambda: len(builds) == 2)
    # Stopped rather than restarted again, so the registry lets go of it.
    await eventually(lambda: system.refs.lookup(ref.path) is None)


async def test_a_restart_into_a_stopped_behavior_stops_the_actor(system: ActorSystem):
    # Deferred construction is allowed to decide there is nothing to run. On a
    # restart that means the actor goes rather than coming back inert.
    builds: list[int] = []

    def build(ctx: ActorContext[Job]) -> Behavior[Job]:
        builds.append(len(builds))
        if len(builds) > 1:
            return Behaviors.stopped()

        async def on_message(message: Job) -> Behavior[Job]:
            raise BoomError("boom")

        return Behaviors.receive_message(on_message)

    ref = system.spawn(
        Behaviors.supervise(Behaviors.setup(build)).on_failure(RESTART, on=BoomError),
        name="giving-up",
    )
    ref.tell(Job(item=1))

    await eventually(lambda: len(builds) == 2)
    await eventually(lambda: system.refs.lookup(ref.path) is None)


async def test_deferred_construction_that_never_settles_is_refused(
    system: ActorSystem,
):
    # A setup returning another setup forever would spin at spawn time. It is
    # called a loop after a bounded number of rounds and raises at the spawn,
    # which is where somebody can act on it.
    def build(ctx: ActorContext[Job]) -> Behavior[Job]:
        return Behaviors.setup(build)

    with pytest.raises(BehaviorTypeError, match="deferred construction"):
        system.spawn(Behaviors.setup(build), name="never-settles")


def layered(seen: list[str], strict: SupervisorStrategy) -> Behavior[Job]:
    """An actor with two restart strategies, one per exception type.

    `Job(fail=True)` raises `BoomError`, governed by `strict`. `Job(item=-1)`
    raises `OtherError`, governed by a strategy generous enough never to stop
    the actor itself. The outer wrapper is checked first, so `strict` is the
    outer one.
    """

    def build(ctx: ActorContext[Job]) -> Behavior[Job]:
        seen.append("setup")

        async def on_message(message: Job) -> Behavior[Job]:
            if message.fail:
                raise BoomError("boom")
            if message.item < 0:
                raise OtherError("other")
            return Behaviors.same()

        async def on_signal(ctx: ActorContext[Job], signal: Signal) -> Behavior[Job]:
            seen.append(type(signal).__name__)
            return Behaviors.same()

        return Behaviors.receive_message(on_message, on_signal=on_signal)

    lenient = Behaviors.supervise(Behaviors.setup(build)).on_failure(
        SupervisorStrategy.restart(max_restarts=50, window=timedelta(milliseconds=40)),
        on=OtherError,
    )
    return Behaviors.supervise(lenient).on_failure(strict, on=BoomError)


async def test_one_strategys_restarts_do_not_spend_anothers_allowance(
    manual_time: ManualTime, system: ActorSystem
):
    seen: list[str] = []
    strict = SupervisorStrategy.restart(max_restarts=3, window=timedelta(minutes=10))
    actor = system.spawn(layered(seen, strict), name="worker")

    # Three failures of the type the other layer governs.
    for _ in range(3):
        actor.tell(Job(item=-1))
    await eventually(lambda: seen.count("setup") == 4)

    # The first failure of the strict type. Its own budget is untouched, so
    # it must restart. Sharing one deque across layers stopped the actor here.
    actor.tell(Job(fail=True))
    await eventually(lambda: seen.count("setup") == 5)

    actor.tell(Job(item=1))
    # A wrongful stop would follow at once, and nothing here waits on time,
    # so a settled loop is the proof that none is coming.
    await manual_time.advance(timedelta(0))
    assert "PostStop" not in seen


async def test_a_short_window_does_not_prune_another_strategys_restarts(
    manual_time: ManualTime, system: ActorSystem
):
    seen: list[str] = []
    strict = SupervisorStrategy.restart(max_restarts=2, window=timedelta(minutes=10))
    actor = system.spawn(layered(seen, strict), name="worker")

    # Two strict failures spend the strict budget exactly.
    actor.tell(Job(fail=True))
    actor.tell(Job(fail=True))
    await eventually(lambda: seen.count("setup") == 3)

    # Long enough that those two are outside the other layer's 40ms window,
    # then a failure that layer governs. Pruning by the failure's own window
    # against a shared deque threw the strict timestamps away here.
    await manual_time.advance(timedelta(seconds=1))
    actor.tell(Job(item=-1))
    await eventually(lambda: seen.count("setup") == 4)

    # A third strict failure, still inside the strict ten-minute window and
    # over its limit of two. It must stop the actor.
    actor.tell(Job(fail=True))
    await eventually(lambda: "PostStop" in seen)

    assert seen.count("setup") == 4


async def test_a_backoff_counts_only_the_restarts_its_own_layer_made(
    manual_time: ManualTime, system: ActorSystem
):
    seen: list[str] = []
    strict = SupervisorStrategy.restart(
        backoff=Backoff(
            min_backoff=MIN_BACKOFF,
            max_backoff=MAX_BACKOFF,
            random_factor=0.0,
        )
    )
    actor = system.spawn(layered(seen, strict), name="worker")

    # Three restarts belonging to the other layer.
    for _ in range(3):
        actor.tell(Job(item=-1))
    await eventually(lambda: seen.count("setup") == 4)

    # The strict layer has restarted nothing yet, so its first backoff is the
    # minimum, to the millisecond. Counting every layer's restarts made the
    # exponent 3 here, and this first wait eight times as long.
    actor.tell(Job(fail=True))
    await manual_time.advance(MIN_BACKOFF - timedelta(milliseconds=1))
    assert seen.count("setup") == 4
    await manual_time.advance(timedelta(milliseconds=1))
    assert seen.count("setup") == 5


def _failing_setup() -> Behavior[Ping]:
    """A behavior whose deferred construction raises."""

    def build(ctx: ActorContext[Ping]) -> Behavior[Ping]:
        raise BoomError("construction failed")

    return Behaviors.setup(build)


def _switching(seen: list[str]) -> Behavior[Ping]:
    """An actor that records its lifecycle and, on `Ping(n=1)`, returns a failing setup.

    Every other ping is recorded and handled in place.
    """

    def build(ctx: ActorContext[Ping]) -> Behavior[Ping]:
        seen.append("setup")

        async def on_message(ctx: ActorContext[Ping], message: Ping) -> Behavior[Ping]:
            seen.append(f"ping {message.n}")
            if message.n == 1:
                return _failing_setup()
            return Behaviors.same()

        async def on_signal(ctx: ActorContext[Ping], signal: Signal) -> Behavior[Ping]:
            seen.append(type(signal).__name__)
            return Behaviors.same()

        return Behaviors.receive(on_message, Ping, on_signal=on_signal)

    return Behaviors.setup(build)


async def test_a_setup_returned_from_a_handler_is_supervised(system: ActorSystem):
    seen: list[str] = []
    actor = system.spawn(
        Behaviors.supervise(_switching(seen)).on_failure(RESTART), name="actor"
    )

    actor.tell(Ping(n=1))
    actor.tell(Ping(n=2))

    # The failed construction is a restart like any other failure: the stop
    # hook of the failed incarnation runs, the original setup runs again, and
    # the next message reaches the new incarnation.
    await eventually(lambda: "ping 2" in seen)
    assert seen == ["setup", "ping 1", "PreRestart", "setup", "ping 2"]


async def test_a_setup_returned_from_a_handler_can_be_resumed(system: ActorSystem):
    seen: list[str] = []
    actor = system.spawn(
        Behaviors.supervise(_switching(seen)).on_failure(SupervisorStrategy.resume()),
        name="actor",
    )

    actor.tell(Ping(n=1))
    actor.tell(Ping(n=2))

    # Resuming keeps the behavior the actor had, since the new one was never
    # built.
    await eventually(lambda: "ping 2" in seen)
    assert seen == ["setup", "ping 1", "ping 2"]


async def test_an_unsupervised_setup_failure_from_a_handler_runs_the_stop_hook(
    system: ActorSystem,
):
    seen: list[str] = []
    actor = system.spawn(_switching(seen), name="actor")

    actor.tell(Ping(n=1))

    await eventually(lambda: "PostStop" in seen)
    assert seen == ["setup", "ping 1", "PostStop"]
    await eventually(lambda: system.refs.lookup(actor.path) is None)


async def test_a_setup_returned_from_a_signal_handler_is_supervised(
    system: ActorSystem,
):
    seen: list[str] = []

    def build(ctx: ActorContext[Ping]) -> Behavior[Ping]:
        seen.append("setup")
        child = ctx.spawn(
            Behaviors.receive_message(_stop_on_ping, msg_type=Ping), "child"
        )
        ctx.watch(child)

        async def on_message(ctx: ActorContext[Ping], message: Ping) -> Behavior[Ping]:
            seen.append(f"ping {message.n}")
            child.tell(message)
            return Behaviors.same()

        async def on_signal(ctx: ActorContext[Ping], signal: Signal) -> Behavior[Ping]:
            seen.append(type(signal).__name__)
            if isinstance(signal, Terminated):
                return _failing_setup()
            return Behaviors.same()

        return Behaviors.receive(on_message, Ping, on_signal=on_signal)

    actor = system.spawn(
        Behaviors.supervise(Behaviors.setup(build)).on_failure(RESTART), name="actor"
    )

    actor.tell(Ping(n=1))

    await eventually(lambda: seen.count("setup") == 2)
    assert seen == ["setup", "ping 1", "Terminated", "PreRestart", "setup"]


async def test_a_resumed_construction_failure_leaves_nothing_it_started(
    system: ActorSystem,
):
    seen: list[str] = []

    def half_built(timers: TimerScheduler[Ping]) -> Behavior[Ping]:
        def build(ctx: ActorContext[Ping]) -> Behavior[Ping]:
            helper = ctx.spawn(
                Behaviors.receive_message(_stop_on_ping, msg_type=Ping), "helper"
            )
            ctx.watch(helper)
            timers.start_single("tick", Ping(n=99), timedelta(seconds=30))
            seen.append("built")
            raise BoomError("construction failed")

        return Behaviors.setup(build)

    async def on_message(ctx: ActorContext[Ping], message: Ping) -> Behavior[Ping]:
        seen.append(f"ping {message.n}")
        return Behaviors.with_timers(half_built)

    async def on_signal(ctx: ActorContext[Ping], signal: Signal) -> Behavior[Ping]:
        seen.append(type(signal).__name__)
        return Behaviors.same()

    actor = system.spawn(
        Behaviors.supervise(
            Behaviors.receive(on_message, Ping, on_signal=on_signal)
        ).on_failure(SupervisorStrategy.resume()),
        name="actor",
    )

    actor.tell(Ping(n=1))
    actor.tell(Ping(n=2))

    # The second attempt gets as far as the first. It could not while the
    # first attempt's helper was still alive and holding the name.
    await eventually(lambda: seen.count("built") == 2)
    assert seen == ["ping 1", "built", "ping 2", "built"]
    assert [p for p in system.refs.paths() if p.name == "helper"] == []
    assert cell_of(actor).timers.keys == ()


async def test_a_handler_that_returns_nothing_is_a_failure(
    system: ActorSystem, caplog: pytest.LogCaptureFixture
):
    async def on_message(message: Ping) -> Any:
        return None

    actor = system.spawn(Behaviors.receive_message(on_message), name="actor")
    with caplog.at_level(logging.ERROR, logger="tapio.actor"):
        actor.tell(Ping(n=1))
        await eventually(lambda: not cell_of(actor).is_alive)

    assert "expected a Behavior, got None" in caplog.text


async def test_a_handler_that_returns_nothing_can_be_resumed(system: ActorSystem):
    seen: list[int] = []

    async def on_message(message: Ping) -> Any:
        seen.append(message.n)

    actor = system.spawn(
        Behaviors.supervise(Behaviors.receive_message(on_message)).on_failure(
            SupervisorStrategy.resume(), on=BehaviorTypeError
        ),
        name="actor",
    )
    for n in range(3):
        actor.tell(Ping(n=n))

    await eventually(lambda: seen == [0, 1, 2])


async def _await_cancelled() -> None:
    """Wait for something that somebody else has cancelled."""
    shared: asyncio.Future[None] = asyncio.get_running_loop().create_future()
    shared.cancel()
    await shared


def _awaits_cancelled(seen: list[str], *, during: str) -> Behavior[Job]:
    """Record like `recording`, and await something cancelled in one handler."""

    def build(ctx: ActorContext[Job]) -> Behavior[Job]:
        seen.append("setup")

        async def on_message(ctx: ActorContext[Job], message: Job) -> Behavior[Job]:
            seen.append(f"job {message.item}")
            if message.item == during_item:
                await _await_cancelled()
            if message.fail:
                raise BoomError("boom")
            return Behaviors.same()

        async def on_signal(ctx: ActorContext[Job], signal: Signal) -> Behavior[Job]:
            seen.append(type(signal).__name__)
            if type(signal).__name__ == during:
                await _await_cancelled()
            return Behaviors.same()

        return Behaviors.receive(on_message, on_signal=on_signal)

    during_item = 1 if during == "message" else None
    return Behaviors.setup(build)


async def test_awaiting_something_cancelled_is_a_failure_that_restarts(
    system: ActorSystem, caplog: pytest.LogCaptureFixture
):
    seen: list[str] = []
    actor = system.spawn(
        Behaviors.supervise(_awaits_cancelled(seen, during="message")).on_failure(
            RESTART
        ),
        name="actor",
    )

    with caplog.at_level(logging.WARNING, logger="tapio.actor"):
        actor.tell(Job(item=1))
        actor.tell(Job(item=2))
        await eventually(lambda: "job 2" in seen)

    assert seen == ["setup", "job 1", "PreRestart", "setup", "job 2"]
    assert "something this actor was waiting for was cancelled" in caplog.text


async def test_awaiting_something_cancelled_unsupervised_runs_the_stop_hook(
    system: ActorSystem,
):
    seen: list[str] = []
    actor = system.spawn(_awaits_cancelled(seen, during="message"), name="actor")

    actor.tell(Job(item=1))
    await eventually(lambda: not cell_of(actor).is_alive)

    assert seen == ["setup", "job 1", "PostStop"]


async def test_awaiting_something_cancelled_in_a_signal_handler_is_a_failure(
    system: ActorSystem,
):
    seen: list[str] = []
    victim = system.spawn(
        Behaviors.receive_message(_stop_on_ping, msg_type=Ping), name="victim"
    )
    actor = system.spawn(
        Behaviors.supervise(_awaits_cancelled(seen, during="Terminated")).on_failure(
            RESTART
        ),
        name="actor",
    )
    cell_of(actor).watch(victim)

    victim.tell(Ping(n=1))
    await eventually(lambda: "Terminated" in seen)
    actor.tell(Job(item=2))
    await eventually(lambda: "job 2" in seen)

    assert seen == ["setup", "Terminated", "PreRestart", "setup", "job 2"]


async def test_awaiting_something_cancelled_in_pre_restart_does_not_stop_the_restart(
    system: ActorSystem,
):
    seen: list[str] = []
    actor = system.spawn(
        Behaviors.supervise(_awaits_cancelled(seen, during="PreRestart")).on_failure(
            RESTART
        ),
        name="actor",
    )

    actor.tell(Job(fail=True))
    actor.tell(Job(item=2))
    await eventually(lambda: "job 2" in seen)

    assert seen == ["setup", "job 0", "PreRestart", "setup", "job 2"]


async def test_an_adapter_that_reads_something_cancelled_is_a_failure(
    system: ActorSystem,
):
    seen: list[str] = []
    adapters: list[ActorRef[Ping]] = []

    def translate(message: Ping) -> Job:
        shared: asyncio.Future[Job] = asyncio.get_running_loop().create_future()
        shared.cancel()
        return shared.result()

    actor = system.spawn(
        recording(
            seen,
            strategy=SupervisorStrategy.resume(),
            on_setup=lambda ctx: adapters.append(ctx.message_adapter(translate)),
        ),
        name="actor",
    )

    adapters[0].tell(Ping(n=1))
    actor.tell(Job(item=2))
    await eventually(lambda: "job 2" in seen)

    assert seen == ["setup", "job 2"]


async def test_a_rebuild_that_reads_something_cancelled_stops_the_actor(
    system: ActorSystem, caplog: pytest.LogCaptureFixture
):
    rebuilding = False

    def read_shared(ctx: ActorContext[Job]) -> None:
        nonlocal rebuilding
        if rebuilding:
            shared: asyncio.Future[None] = asyncio.get_running_loop().create_future()
            shared.cancel()
            shared.result()
        rebuilding = True

    actor = system.spawn(
        recording([], strategy=RESTART, on_setup=read_shared), name="actor"
    )

    with caplog.at_level(logging.ERROR, logger="tapio.actor"):
        actor.tell(Job(fail=True))
        await eventually(lambda: not cell_of(actor).is_alive)

    assert "failed while restarting; stopping" in caplog.text


async def test_cancelling_the_actor_itself_is_not_a_failure(manual_time: ManualTime):
    seen: list[str] = []
    entered = asyncio.Event()

    async def on_message(message: Ping) -> Behavior[Ping]:
        seen.append(f"ping {message.n}")
        entered.set()
        await asyncio.Event().wait()
        return Behaviors.same()

    async def on_signal(ctx: ActorContext[Ping], signal: Signal) -> Behavior[Ping]:
        seen.append(type(signal).__name__)
        return Behaviors.same()

    with assert_no_leaked_tasks():
        system = ActorSystem("wedged")
        actor = system.spawn(
            Behaviors.supervise(
                Behaviors.receive_message(on_message, on_signal=on_signal)
            ).on_failure(RESTART),
            name="actor",
        )
        actor.tell(Ping(n=1))
        await entered.wait()
        # Shutdown cancels the handler at its deadline. Read as a failure, the
        # actor would go on to its next signal.
        await terminate_system(system)

    assert seen == ["ping 1"]


async def _stop_on_ping(message: Ping) -> Behavior[Ping]:
    return Behaviors.stopped()
