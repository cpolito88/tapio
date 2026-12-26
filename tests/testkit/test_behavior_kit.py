"""Running one behavior with no system, and reading back what it did."""

import importlib
from typing import Any

import pytest

from tapio import Behavior, Behaviors, Message
from tapio.actor import (
    AbstractBehavior,
    ActorContext,
    ActorPath,
    ActorRef,
    DeadLetterReason,
    MailboxConfig,
    PostStop,
    Signal,
    StashBuffer,
    SupervisorStrategy,
)
from tapio.errors import (
    ActorNameError,
    BehaviorTypeError,
    MessageTypeError,
    TapioError,
)
from tapio.testkit import (
    BehaviorTestKit,
    DeadLettered,
    IsolatedTapioSettings,
    SpawnedChild,
    Watched,
)


class Count(Message):
    """What the counter answers with."""

    value: int


class Increment(Message):
    """Adds one."""


class GetCount(Message):
    """Asks for the total."""

    reply_to: ActorRef[Count]


class Job(Message):
    """A unit of work for a spawned child."""

    item: int


def counter() -> Behavior[Increment | GetCount]:
    """A counter in the functional style, with the count in a closure."""

    def build(
        ctx: ActorContext[Increment | GetCount],
    ) -> Behavior[Increment | GetCount]:
        total = 0

        async def on_message(
            message: Increment | GetCount,
        ) -> Behavior[Increment | GetCount]:
            nonlocal total
            if isinstance(message, Increment):
                total += 1
                return Behaviors.same()
            message.reply_to.tell(Count(value=total))
            return Behaviors.same()

        return Behaviors.receive_message(on_message, msg_type=Increment | GetCount)

    return Behaviors.setup(build)


class ClassCounter(AbstractBehavior[Increment | GetCount]):
    """The same counter in the class-based style."""

    def __init__(self, ctx: ActorContext[Increment | GetCount]) -> None:
        """Start at zero."""
        super().__init__(ctx)
        self._total = 0

    async def on_message(
        self, message: Increment | GetCount
    ) -> Behavior[Increment | GetCount]:
        """Count, or answer."""
        if isinstance(message, Increment):
            self._total += 1
            return Behaviors.same()
        message.reply_to.tell(Count(value=self._total))
        return Behaviors.same()


async def test_a_behavior_runs_with_no_system_at_all():
    kit: BehaviorTestKit[Increment | GetCount] = BehaviorTestKit(counter())

    await kit.run(Increment())
    await kit.run(Increment())
    await kit.run(GetCount(reply_to=kit.self_ref))

    # Nothing was scheduled and nothing was awaited: the handler ran to
    # completion inside `run`, so there is nothing to poll for.
    assert kit.self_inbox == [Count(value=2)]


async def test_setup_runs_when_the_kit_is_built():
    started: list[str] = []

    def build(ctx: ActorContext[Increment]) -> Behavior[Increment]:
        started.append("setup")

        async def on_message(message: Increment) -> Behavior[Increment]:
            return Behaviors.same()

        return Behaviors.receive_message(on_message, msg_type=Increment)

    BehaviorTestKit(Behaviors.setup(build))

    assert started == ["setup"]


async def test_the_class_based_style_works_the_same():
    kit: BehaviorTestKit[Increment | GetCount] = BehaviorTestKit(
        Behaviors.setup(ClassCounter)
    )

    await kit.run(Increment())
    await kit.run(GetCount(reply_to=kit.self_ref))

    assert kit.self_inbox == [Count(value=1)]


async def test_a_message_of_the_wrong_type_is_refused():
    kit: BehaviorTestKit[Increment | GetCount] = BehaviorTestKit(counter())

    with pytest.raises(MessageTypeError):
        await kit.run(Job(item=1))  # type: ignore[arg-type]


async def test_the_kit_ignores_the_environment(monkeypatch: pytest.MonkeyPatch):
    # A user's suite has no fixture clearing `TAPIO_*`. An exported variable
    # would otherwise switch off the content validation `run` promises.
    monkeypatch.setenv("TAPIO_VALIDATE_ON_TELL", "0")

    kit = BehaviorTestKit(counter())

    assert kit._settings.validate_on_tell is True


async def test_the_kit_refuses_a_name_no_path_could_hold():
    def build(ctx: ActorContext[Increment]) -> Behavior[Increment]:
        ctx.spawn(_sink(), "bad name")
        return Behaviors.ignore()

    with pytest.raises(ActorNameError, match="cannot spawn"):
        BehaviorTestKit(Behaviors.setup(build))


async def test_spawns_are_recorded_with_the_ref_that_was_handed_back():
    def build(ctx: ActorContext[Increment]) -> Behavior[Increment]:
        worker = ctx.spawn(_sink(), "worker", MailboxConfig(capacity=10))

        async def on_message(message: Increment) -> Behavior[Increment]:
            worker.tell(Job(item=1))
            return Behaviors.same()

        return Behaviors.receive_message(on_message, msg_type=Increment)

    kit: BehaviorTestKit[Increment] = BehaviorTestKit(Behaviors.setup(build))
    await kit.run(Increment())

    assert kit.effects == (
        SpawnedChild("worker", _sink(), None, kit.child("worker").ref),
    )
    assert kit.child("worker").inbox == [Job(item=1)]
    assert kit.child("worker").mailbox == MailboxConfig(capacity=10)


async def test_an_anonymous_spawn_gets_a_generated_name():
    def build(ctx: ActorContext[Increment]) -> Behavior[Increment]:
        ctx.spawn_anonymous(_sink())

        async def on_message(message: Increment) -> Behavior[Increment]:
            return Behaviors.same()

        return Behaviors.receive_message(on_message, msg_type=Increment)

    kit: BehaviorTestKit[Increment] = BehaviorTestKit(Behaviors.setup(build))

    assert kit.children[0].name == "$1"


async def test_a_chosen_name_with_the_generated_prefix_is_refused():
    def build(ctx: ActorContext[Increment]) -> Behavior[Increment]:
        ctx.spawn(_sink(), "$1")
        return Behaviors.ignore()

    with pytest.raises(ActorNameError, match="reserved"):
        BehaviorTestKit(Behaviors.setup(build))


async def test_asking_for_a_child_that_was_never_spawned_says_which_were():
    kit: BehaviorTestKit[Increment | GetCount] = BehaviorTestKit(counter())

    with pytest.raises(AssertionError, match="no child named 'worker'"):
        kit.child("worker")


async def test_watches_are_recorded():
    target: ActorRef[Job] = ActorRef(
        BehaviorTestKit(counter()).ctx.path.parent.child("other", uid=3)
    )

    def build(ctx: ActorContext[Increment]) -> Behavior[Increment]:
        ctx.watch(target)

        async def on_message(message: Increment) -> Behavior[Increment]:
            ctx.unwatch(target)
            return Behaviors.same()

        return Behaviors.receive_message(on_message, msg_type=Increment)

    kit: BehaviorTestKit[Increment] = BehaviorTestKit(Behaviors.setup(build))
    await kit.run(Increment())

    assert kit.effects == (
        Watched(target, watching=True),
        Watched(target, watching=False),
    )


async def test_dead_letters_are_recorded_with_the_reason_and_the_message():
    unreachable = ActorPath.root("sys").child("user").child("gone", uid=1)
    job = Job(item=7)

    async def on_message(ctx: ActorContext[Job], message: Job) -> Behavior[Job]:
        ctx.dead_letter(
            message,
            unreachable,
            DeadLetterReason.UNKNOWN_RECIPIENT,
            detail="nowhere to route it",
        )
        return Behaviors.same()

    kit: BehaviorTestKit[Job] = BehaviorTestKit(Behaviors.receive(on_message))
    await kit.run(job)

    # The reason alone is what most tests care about, so an effect compares
    # equal to it. The message is the object the handler was given. Read
    # first: comparing the tuple to one of strings settles its item type for
    # everything after it.
    recorded = kit.effects[0]
    assert kit.effects == (DeadLetterReason.UNKNOWN_RECIPIENT,)
    assert isinstance(recorded, DeadLettered)
    assert recorded.message is job
    assert recorded.recipient == unreachable
    assert recorded.detail == "nowhere to route it"
    assert "unknown-recipient" in repr(recorded)


async def test_a_behavior_that_stops_says_so():
    async def on_message(message: Increment) -> Behavior[Increment]:
        return Behaviors.stopped()

    kit: BehaviorTestKit[Increment] = BehaviorTestKit(
        Behaviors.receive_message(on_message, msg_type=Increment)
    )

    await kit.run(Increment())

    assert kit.is_stopped
    with pytest.raises(AssertionError, match="has stopped"):
        await kit.run(Increment())


async def test_switching_behavior_is_what_the_next_message_meets():
    async def second(message: Increment) -> Behavior[Increment]:
        return Behaviors.stopped()

    async def first(message: Increment) -> Behavior[Increment]:
        return Behaviors.receive_message(second, msg_type=Increment)

    kit: BehaviorTestKit[Increment] = BehaviorTestKit(
        Behaviors.receive_message(first, msg_type=Increment)
    )

    await kit.run(Increment())
    await kit.run(Increment())

    assert kit.is_stopped


async def test_signals_are_delivered_by_hand():
    seen: list[str] = []

    async def on_message(message: Increment) -> Behavior[Increment]:
        return Behaviors.same()

    async def on_signal(
        ctx: ActorContext[Increment], signal: object
    ) -> Behavior[Increment]:
        seen.append(type(signal).__name__)
        return Behaviors.same()

    kit: BehaviorTestKit[Increment] = BehaviorTestKit(
        Behaviors.receive_message(on_message, msg_type=Increment, on_signal=on_signal)
    )

    await kit.signal(PostStop())

    assert seen == ["PostStop"]


async def test_a_message_handler_that_returns_nothing_raises():
    async def on_message(message: Job) -> Any:
        return None

    kit = BehaviorTestKit(Behaviors.receive_message(on_message))

    with pytest.raises(BehaviorTypeError, match="expected a Behavior, got None"):
        await kit.run(Job(item=1))


async def test_a_signal_handler_that_returns_nothing_changes_nothing():
    async def on_message(message: Job) -> Behavior[Job]:
        return Behaviors.same()

    async def on_signal(ctx: ActorContext[Job], signal: Signal) -> Any:
        return None

    behavior = Behaviors.receive_message(on_message, on_signal=on_signal)
    kit = BehaviorTestKit(behavior)

    await kit.signal(PostStop())

    assert kit.behavior is behavior


async def test_a_failing_handler_raises_into_the_test():
    async def on_message(message: Increment) -> Behavior[Increment]:
        msg = "boom"
        raise RuntimeError(msg)

    kit: BehaviorTestKit[Increment] = BehaviorTestKit(
        Behaviors.supervise(
            Behaviors.receive_message(on_message, msg_type=Increment)
        ).on_failure(SupervisorStrategy.restart())
    )

    # The strategy is visible, and it is not applied. What a cell does with a
    # failure is a test that needs a cell.
    assert kit.supervision == (SupervisorStrategy.restart(),)
    with pytest.raises(RuntimeError, match="boom"):
        await kit.run(Increment())


async def test_a_behavior_with_no_message_type_is_refused():
    with pytest.raises(BehaviorTypeError, match="carries no message type"):
        BehaviorTestKit(Behaviors.same())


async def test_timers_and_stash_need_a_real_system():
    with pytest.raises(TapioError, match="timers"):
        BehaviorTestKit(Behaviors.with_timers(lambda timers: _sink()))

    with pytest.raises(TapioError, match="stash"):
        BehaviorTestKit(Behaviors.with_stash(10, lambda stash: _sink()))


async def test_a_replay_needs_a_real_system():
    stash: StashBuffer[Job] = StashBuffer(1)

    with pytest.raises(TapioError, match="mailbox"):
        BehaviorTestKit(stash.unstash_all(_sink()))


async def test_a_setup_returned_from_a_handler_can_stop():
    def nothing_to_run(ctx: ActorContext[Job]) -> Behavior[Job]:
        return Behaviors.stopped()

    async def on_message(message: Job) -> Behavior[Job]:
        return Behaviors.setup(nothing_to_run)

    kit: BehaviorTestKit[Job] = BehaviorTestKit(
        Behaviors.receive_message(on_message, msg_type=Job)
    )
    await kit.run(Job(item=1))

    assert kit.is_stopped


async def test_a_returned_behavior_replaces_the_strategies_only_if_it_declares_any():
    resume = SupervisorStrategy.resume()
    restart = SupervisorStrategy.restart()

    async def on_message(message: Job) -> Behavior[Job]:
        nxt = Behaviors.receive_message(on_message, msg_type=Job)
        if message.item == 1:
            return Behaviors.supervise(nxt).on_failure(resume)
        return nxt

    kit: BehaviorTestKit[Job] = BehaviorTestKit(
        Behaviors.supervise(
            Behaviors.receive_message(on_message, msg_type=Job)
        ).on_failure(restart)
    )

    await kit.run(Job(item=2))
    assert kit.supervision == (restart,)
    await kit.run(Job(item=1))
    assert kit.supervision == (resume,)


async def test_resolving_a_ref_needs_a_real_system():
    kit: BehaviorTestKit[Increment | GetCount] = BehaviorTestKit(counter())

    with pytest.raises(TapioError, match="live runtime"):
        await kit.ctx.resolve("tapio://other@127.0.0.1:1/user/x#1", expect=Increment)


async def test_a_blocking_call_runs_inline():
    seen: list[int] = []

    async def on_message(
        ctx: ActorContext[Increment], message: Increment
    ) -> Behavior[Increment]:
        seen.append(await ctx.run_blocking(lambda: 42))
        return Behaviors.same()

    kit: BehaviorTestKit[Increment] = BehaviorTestKit(Behaviors.receive(on_message))
    await kit.run(Increment())

    assert seen == [42]


async def test_validation_follows_the_settings_it_was_given():
    off = IsolatedTapioSettings(validate_on_tell=False)
    kit: BehaviorTestKit[Increment | GetCount] = BehaviorTestKit(
        counter(), settings=off
    )

    # Step 2 is unconditional, so the type check survives the setting.
    with pytest.raises(MessageTypeError):
        await kit.run(Job(item=1))  # type: ignore[arg-type]


def _sink() -> Behavior[Job]:
    """A child behavior for the spawn tests to hand around."""

    async def on_message(message: Job) -> Behavior[Job]:
        return Behaviors.same()

    return Behaviors.receive_message(on_message, msg_type=Job)


@pytest.mark.parametrize("module", ["tapio.testkit", "tapio.testkit.behavior"])
def test_the_old_name_of_a_spawned_child_still_works_and_warns(module: str):
    package = importlib.import_module(module)

    with pytest.warns(DeprecationWarning, match="renamed SpawnedChild"):
        old = package.Spawned

    assert old is SpawnedChild


def test_a_name_the_kit_never_had_is_still_an_attribute_error():
    import tapio.testkit

    with pytest.raises(AttributeError, match="no attribute 'Spawnd'"):
        _ = tapio.testkit.Spawnd  # type: ignore[attr-defined]
