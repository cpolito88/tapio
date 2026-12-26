"""`BehaviorTestKit`: one behavior, no system, no mailbox, no scheduling.

A behavior is a function from a message to the next behavior. Most of what
there is to test about one is that function: what it returns, what it sends,
and what it spawns. None of that needs a running actor system, and testing it
without one makes the test deterministic by construction. There is no loop to
yield to, so there is nothing to wait for and nothing to poll.

```python
kit = BehaviorTestKit(counter(), msg_type=Increment | GetCount)
await kit.run(Increment())
await kit.run(GetCount(reply_to=kit.self_ref))

assert kit.self_inbox == [Count(value=1)]
assert kit.effects == ("worker",)
```

`run` is awaited, unlike Pekko's, because tapio's handlers are coroutines. It
is still synchronous in the sense that matters: it runs the handler to
completion and returns, with nothing else running in between.

Two things it deliberately does not do.

**It does not supervise.** A handler that raises raises into the test, where a
unit test wants it. Supervision is about what a cell does with that failure,
so it is tested with a real system and a `TestProbe`.

**It does not deliver.** A ref handed out here records what it was told
instead of enqueuing it. That is what makes the assertions above possible, and
it is why the message a `reply_to` receives is the object that was sent.
"""

import warnings
from typing import TYPE_CHECKING, Any, Generic, TypeVar, final

from tapio.actor.behavior import (
    Behavior,
    Directive,
    ReceivingBehavior,
    directive_of,
)
from tapio.actor.construction import construct
from tapio.actor.context import ActorContext
from tapio.actor.mailbox import MailboxConfig
from tapio.actor.path import ActorPath
from tapio.actor.ref import ActorRef
from tapio.actor.signals import Signal
from tapio.actor.stash import StashBuffer
from tapio.actor.supervision import SupervisorStrategy
from tapio.actor.timers import TimerScheduler
from tapio.errors import ActorNameError, BehaviorTypeError, TapioError
from tapio.logging import ActorLogAdapter, actor_logger
from tapio.message import Message
from tapio.settings import TapioSettings
from tapio.testkit.settings import IsolatedTapioSettings
from tapio.validation import MessageType, normalize_msg_type, resolve_validator

__all__ = [
    "BehaviorTestKit",
    "DeadLettered",
    "Effect",
    "RecordingRef",
    "SpawnedChild",
    "Watched",
]

T = TypeVar("T", bound=Message)
U = TypeVar("U", bound=Message)
R = TypeVar("R")


class Effect:
    """Something a behavior asked its context to do."""

    __slots__ = ()


@final
class SpawnedChild(Effect):
    """The behavior started a child.

    Named apart from [Spawned][tapio.remote.spawner.Spawned], the reply a
    remote spawner sends, which is a different thing that `tapio` also
    exports. `Spawned` still works here, with a deprecation warning.
    """

    __slots__ = ("behavior", "inbox", "mailbox", "name", "ref")

    def __init__(
        self,
        name: str,
        behavior: Behavior[Any],
        mailbox: MailboxConfig | None,
        ref: "RecordingRef[Any]",
    ) -> None:
        """Record one spawn, and the ref that was handed back for it."""
        self.name = name
        """The child's name. Generated names begin with `$`."""
        self.behavior = behavior
        """The behavior it was started with, to assert on or to test in turn."""
        self.mailbox = mailbox
        """The mailbox configuration it was given, or `None` for the default."""
        self.ref = ref
        """The ref the behavior received back."""
        self.inbox = ref.inbox
        """What the behavior has sent to that child so far."""

    def __eq__(self, other: object) -> bool:
        """Equal to another spawn of the same name, and to that name.

        Comparing against the bare name is what makes the common assertion
        read well: `assert kit.effects == ("worker",)`. Comparing the behavior
        objects would test identity of a closure, which says nothing.
        """
        if isinstance(other, SpawnedChild):
            return self.name == other.name
        if isinstance(other, str):
            return self.name == other
        return NotImplemented

    def __hash__(self) -> int:
        """Hash by name, to match equality."""
        return hash(self.name)

    def __repr__(self) -> str:
        """Render the name and what it was started with."""
        return f"SpawnedChild({self.name!r}, {self.behavior!r})"


@final
class Watched(Effect):
    """The behavior started or stopped watching another actor."""

    __slots__ = ("ref", "watching")

    def __init__(self, ref: ActorRef[Any], *, watching: bool) -> None:
        """Record one watch or unwatch."""
        self.ref = ref
        """The actor it was about."""
        self.watching = watching
        """`True` for a watch, `False` for an unwatch."""

    def __eq__(self, other: object) -> bool:
        """Equal when the same actor was watched, or unwatched, either way."""
        if isinstance(other, Watched):
            return self.ref.path == other.ref.path and self.watching == other.watching
        return NotImplemented

    def __hash__(self) -> int:
        """Hash by path and direction, to match equality."""
        return hash((self.ref.path, self.watching))

    def __repr__(self) -> str:
        """Render which way round it was, and about whom."""
        return f"{'Watched' if self.watching else 'Unwatched'}({str(self.ref.path)!r})"


@final
class DeadLettered(Effect):
    """The behavior accounted for a message it could not pass on.

    What a router does with work it cannot route. There is no office here to
    publish to, so the kit records the call and a test asserts on it.
    """

    __slots__ = ("detail", "message", "reason", "recipient")

    def __init__(
        self, message: Message, recipient: ActorPath, reason: str, detail: str | None
    ) -> None:
        """Record one dead letter, as the behavior described it."""
        self.message = message
        """What could not be delivered, as the object that was passed."""
        self.recipient = recipient
        """Where the behavior said it was addressed."""
        self.reason = reason
        """The `DeadLetterReason` constant it gave."""
        self.detail = detail
        """The specifics it added, or `None`."""

    def __eq__(self, other: object) -> bool:
        """Equal on the message and the reason, and to the reason alone.

        The reason is what a test usually cares about, so comparing against
        the bare string reads well: `assert kit.effects == ("mailbox-full",)`.
        The detail is a message for a human and is left out, so a reworded one
        does not fail a test.
        """
        if isinstance(other, DeadLettered):
            return (
                self.message == other.message
                and self.recipient == other.recipient
                and self.reason == other.reason
            )
        if isinstance(other, str):
            return self.reason == other
        return NotImplemented

    def __hash__(self) -> int:
        """Hash by recipient and reason, to match equality."""
        return hash((self.recipient, self.reason))

    def __repr__(self) -> str:
        """Render the reason, the message, and where it was going."""
        return (
            f"DeadLettered({self.reason!r}, {type(self.message).__name__}, "
            f"{str(self.recipient)!r})"
        )


class RecordingRef(ActorRef[T]):
    """A ref that writes messages down instead of delivering them.

    It is what a behavior under test sends to. There is no cell behind it, so
    it cannot be watched and cannot be asked: those need a running system and
    a [TestProbe][tapio.testkit.probe.TestProbe].
    """

    __slots__ = ("inbox",)

    def __init__(self, path: ActorPath) -> None:
        """Create an empty recording ref at a path."""
        super().__init__(path)
        self.inbox: list[T] = []
        """Everything sent to this ref, in order, as the objects sent."""

    def tell(self, message: T) -> None:
        """Record a message.

        Args:
            message: What was sent. It is kept as it is, so an assertion can
                compare by identity as well as by equality.
        """
        self.inbox.append(message)

    async def offer(self, message: T) -> None:
        """Record a message. Nothing here has a mailbox to be full.

        Args:
            message: What was sent.
        """
        self.inbox.append(message)

    def __repr__(self) -> str:
        """Render the path and how much it is holding."""
        return f"RecordingRef({str(self.path)!r}, {len(self.inbox)} message(s))"


class BehaviorTestKit(Generic[T]):
    """One behavior, run by hand, with everything it did written down."""

    __slots__ = (
        "_behavior",
        "_ctx",
        "_host",
        "_settings",
        "_stopped",
        "_supervision",
        "_validate",
    )

    def __init__(
        self,
        behavior: Behavior[T],
        *,
        msg_type: MessageType | None = None,
        name: str = "test",
        system: str = "test",
        settings: TapioSettings | None = None,
    ) -> None:
        """Prepare a behavior for running, evaluating any `setup` at once.

        Args:
            behavior: What to test. `Behaviors.setup(...)` is evaluated here,
                as a cell would evaluate it on spawn.
            msg_type: What it accepts, when the behavior itself cannot say.
                Read from the behavior otherwise.
            name: The actor name this behavior thinks it has.
            system: The system name its path sits in.
            settings: Tunables, for a test about `validate_on_tell`. The
                defaults when omitted, isolated from the environment like the
                fixtures, so an exported `TAPIO_*` variable cannot change what
                a test checks.

        Raises:
            BehaviorTypeError: If the message type cannot be resolved, exactly
                as a spawn would fail.
            TapioError: If the behavior needs a cell to exist at all, which
                `with_timers`, `with_stash` and `unstash_all` do.
        """
        self._settings = settings if settings is not None else IsolatedTapioSettings()
        path = ActorPath.root(system).child("user").child(name, uid=1)
        self._ctx: _KitContext[T] = _KitContext(path)
        self._host = _KitHost(self._ctx)
        self._supervision: tuple[SupervisorStrategy, ...] = ()
        self._stopped = False
        resolved = self._resolve(behavior)
        declared = msg_type if msg_type is not None else resolved.msg_type
        if declared is None:
            msg = (
                f"cannot test {resolved!r}: it carries no message type. Pass "
                "msg_type= to say what it receives, as a spawn would require."
            )
            raise BehaviorTypeError(msg)
        self._validate = resolve_validator(
            msg_type=normalize_msg_type(declared, origin=f"a test kit for {name}"),
            settings=self._settings,
            target=path,
        )
        self._behavior = resolved

    @property
    def self_ref(self) -> "RecordingRef[Any]":
        """A ref to the behavior under test, which records rather than delivers.

        Hand it to the code under test as a `reply_to`, then read `self_inbox`.

        Typed as a ref to anything on purpose. What this is for is standing in
        as the `reply_to` of a request, and a reply belongs to the protocol of
        whoever answers, not to the protocol of the behavior under test. Typed
        as `RecordingRef[T]` it fitted nowhere it is actually used.
        """
        return self._ctx.self_recording

    @property
    def self_inbox(self) -> list[Any]:
        """What the behavior has been sent, in order.

        Anything, for the reason `self_ref` is: what arrives here is usually a
        reply in somebody else's protocol.
        """
        return self._ctx.self_recording.inbox

    @property
    def receptionist_inbox(self) -> list[Any]:
        """What the behavior has told the receptionist, in order.

        The commands are recorded rather than carried out, so a test asserts
        that a behavior registered itself without a system to register in:

        ```python
        assert kit.receptionist_inbox == [
            Receptionist.register(PRICING, kit.self_ref)
        ]
        ```
        """
        return self._ctx.receptionist_recording.inbox

    @property
    def ctx(self) -> ActorContext[T]:
        """The context the behavior is run with."""
        return self._ctx

    @property
    def effects(self) -> tuple[Any, ...]:
        """Everything the behavior asked its context to do, in order.

        Every item is an [Effect][tapio.testkit.behavior.Effect]. The
        annotation is wider than that on purpose. Each effect compares equal
        to a shorthand as well as to another effect, a spawn to its name and a
        dead letter to its reason, and a type checker reads
        `tuple[Effect, ...] == ("worker",)` as a comparison that can never
        hold. Narrowing an item with `isinstance` gives its own fields back,
        and `children` and `child` stay typed as spawns.
        """
        return tuple(self._ctx.effects)

    @property
    def children(self) -> tuple[SpawnedChild, ...]:
        """Just the spawns, which is what most tests are asking about."""
        return tuple(e for e in self._ctx.effects if isinstance(e, SpawnedChild))

    def child(self, name: str) -> SpawnedChild:
        """Return one spawn by name.

        Args:
            name: The child's name.

        Returns:
            The recorded spawn, including the ref and what has been sent to it.

        Raises:
            AssertionError: If nothing by that name was spawned.
        """
        for effect in self.children:
            if effect.name == name:
                return effect
        spawned = [effect.name for effect in self.children]
        msg = f"no child named {name!r} was spawned; {spawned} were"
        raise AssertionError(msg)

    @property
    def supervision(self) -> tuple[SupervisorStrategy, ...]:
        """The strategies wrapped around this behavior, outermost first.

        The kit does not apply them: a handler that raises raises into the
        test. What can be asserted here is that the behavior declared what it
        meant to declare.
        """
        return self._supervision

    @property
    def behavior(self) -> Behavior[T]:
        """What the actor would handle the next message with."""
        return self._behavior

    @property
    def is_stopped(self) -> bool:
        """Whether the behavior has returned `Behaviors.stopped()`."""
        return self._stopped

    async def run(self, message: T) -> Behavior[T]:
        """Handle one message, and become whatever it returned.

        Args:
            message: The message to handle. It is validated against the
                declared message type first, exactly as delivery would.

        Returns:
            What the behavior returned, before it was resolved against the
            current one.

        Raises:
            MessageTypeError: If the message is not of the declared type.
            BehaviorTypeError: If the handler returned something that is not a
                behavior, such as the `None` of a missing `return`.
            AssertionError: If the behavior has already stopped.
            Exception: Whatever the handler raised. The kit does not
                supervise, so a failure surfaces in the test.
        """
        self._validate(message)
        behavior = self._receiving("handle a message")
        nxt = await behavior.receive(self._ctx, message)
        self._become(nxt)
        return nxt

    async def signal(self, signal: Signal) -> Behavior[T]:
        """Deliver one lifecycle signal, and become whatever it returned.

        Args:
            signal: The signal to deliver.

        Returns:
            What the behavior returned.

        Raises:
            AssertionError: If the behavior has already stopped.
        """
        behavior = self._receiving("take a signal")
        nxt = await behavior.receive_signal(self._ctx, signal)
        # A cell takes nothing returned here as no change, so the kit does too.
        if nxt is not None:
            self._become(nxt)
        return nxt

    def _receiving(self, action: str) -> ReceivingBehavior[T]:
        """Return the current behavior, if it is one that can still run."""
        if self._stopped:
            msg = f"the behavior under test has stopped and cannot {action}"
            raise AssertionError(msg)
        if not isinstance(self._behavior, ReceivingBehavior):
            msg = (
                f"the behavior under test is {self._behavior!r}, which handles "
                f"nothing, so it cannot {action}"
            )
            raise AssertionError(msg)
        return self._behavior

    def _become(self, nxt: Behavior[T]) -> None:
        """Apply what a handler returned, the way a cell would."""
        behavior = nxt
        if directive_of(behavior) is None:
            behavior = self._resolve(behavior, keep_supervision=True)
        directive = directive_of(behavior)
        if directive is Directive.STOPPED:
            self._stopped = True
            return
        if directive in (Directive.SAME, Directive.UNHANDLED):
            return
        # `empty` and `ignore` are behaviors in their own right, and a cell
        # keeps them as the current one.
        self._behavior = behavior

    def _resolve(
        self, behavior: Behavior[T], *, keep_supervision: bool = False
    ) -> Behavior[T]:
        """Unwrap supervision and run deferred construction, as a cell does.

        The strategies follow the cell's rule too. A behavior returned by a
        handler that declares none keeps the ones already in force.
        """
        constructed = construct(behavior, self._host)
        if constructed.supervision or not keep_supervision:
            self._supervision = tuple(
                layer.strategy for layer in constructed.supervision
            )
        return constructed.behavior

    def __repr__(self) -> str:
        """Render the current behavior and whether it is still running."""
        state = "stopped" if self._stopped else repr(self._behavior)
        return f"BehaviorTestKit({state})"


class _KitHost(Generic[T]):
    """What deferred construction is given in the kit: a context, and nothing else.

    Timers and a stash belong to a cell and outlive an incarnation, and a
    replay needs a mailbox to replay into. There is none of those here, so
    asking for one is refused with a pointer to the kind of test that has them.
    """

    __slots__ = ("_ctx",)

    def __init__(self, ctx: "_KitContext[T]") -> None:
        """Bind the host to the context a `setup` factory is given."""
        self._ctx = ctx

    @property
    def ctx(self) -> ActorContext[T]:
        """The recording context."""
        return self._ctx

    @property
    def timers(self) -> TimerScheduler[T]:
        """Refuse: timers need a running system."""
        raise _needs_a_system("Behaviors.with_timers", "timers")

    def stash_buffer(self, capacity: int) -> StashBuffer[T]:
        """Refuse: a stash buffer needs a running system."""
        raise _needs_a_system("Behaviors.with_stash", "a stash buffer")

    def unstash(self, buffer: StashBuffer[T]) -> None:
        """Refuse: a replay needs a mailbox to replay into."""
        raise _needs_a_system("unstash_all", "a mailbox to replay into")


def _needs_a_system(what: str, needs: str) -> TapioError:
    """Explain why the kit cannot run a wrapper, and what to use instead."""
    msg = (
        f"cannot test {what} without a running system, because it needs "
        f"{needs} from a cell. Start an ActorSystem and use a TestProbe for "
        "this one."
    )
    return TapioError(msg)


class _KitContext(ActorContext[T]):
    """A context with no cell: it records what it is asked to do."""

    __slots__ = ("_log", "_path", "_receptionist", "_recorded", "_self", "effects")

    def __init__(self, path: ActorPath) -> None:
        """Bind the context to the path its behavior thinks it has."""
        self._path = path
        self._log = actor_logger(path)
        self._self: RecordingRef[T] = RecordingRef(path)
        self._receptionist: RecordingRef[Any] = RecordingRef(
            ActorPath.root(path.system).child("system").child("receptionist", uid=1)
        )
        self._recorded = 0
        self.effects: list[Effect] = []

    @property
    def path(self) -> ActorPath:
        """Where this actor would sit in a tree."""
        return self._path

    @property
    def self_ref(self) -> ActorRef[T]:
        """A ref to the behavior under test."""
        return self._self

    @property
    def self_recording(self) -> RecordingRef[T]:
        """The same ref, typed so a test can read its inbox."""
        return self._self

    @property
    def log(self) -> ActorLogAdapter:
        """A logger tagged with the path, as a real one would be."""
        return self._log

    @property
    def receptionist(self) -> ActorRef[Any]:
        """A ref that records what the behavior tells the receptionist."""
        return self._receptionist

    @property
    def receptionist_recording(self) -> RecordingRef[Any]:
        """The same ref, typed so a test can read its inbox."""
        return self._receptionist

    def spawn(
        self,
        behavior: Behavior[U],
        name: str,
        mailbox: MailboxConfig | None = None,
    ) -> ActorRef[U]:
        """Record a spawn and hand back a ref that records what it is told.

        Raises:
            ActorNameError: If the name starts with `$`, or no actor path
                could hold it, as a running actor would refuse it, so the kit
                does not pass a spawn that fails for real.
        """
        if name.startswith("$"):
            msg = (
                f"cannot spawn {name!r}: names starting with '$' are reserved "
                "for the names spawn_anonymous and message adapters generate"
            )
            raise ActorNameError(msg)
        try:
            self._path.child(name)
        except ValueError as error:
            msg = f"cannot spawn {name!r} under {self._path}: {error}"
            raise ActorNameError(msg) from error
        return self._record_spawn(behavior, name, mailbox)

    def spawn_anonymous(
        self, behavior: Behavior[U], mailbox: MailboxConfig | None = None
    ) -> ActorRef[U]:
        """Record a spawn under a generated name, as a cell would generate one."""
        self._recorded += 1
        return self._record_spawn(behavior, f"${self._recorded}", mailbox)

    def _record_spawn(
        self, behavior: Behavior[U], name: str, mailbox: MailboxConfig | None
    ) -> ActorRef[U]:
        """Record one spawn under a name already known to be acceptable."""
        ref: RecordingRef[U] = RecordingRef(self._path.child(name, uid=1))
        self.effects.append(SpawnedChild(name, behavior, mailbox, ref))
        return ref

    def message_adapter(
        self, adapt: "Any", msg_type: MessageType | None = None
    ) -> ActorRef[Any]:
        """Hand back a ref that records what the adapter would have translated.

        The translation is not run. What an adapter does with a message is the
        adapting function's business, and it is an ordinary function a test can
        call directly.
        """
        self._recorded += 1
        return RecordingRef[Any](self._path.child(f"$adapter-{self._recorded}", uid=1))

    async def run_blocking(self, fn: "Any", /, *args: Any, **kwargs: Any) -> Any:
        """Call the function here and now, since there is no loop to protect.

        The point of the real one is to keep a blocking call off the event
        loop. There is no system here and nothing else running, so calling it
        directly is both simpler and a truer picture of what the handler does
        with the result.
        """
        return fn(*args, **kwargs)

    async def resolve(self, uri: str, *, expect: type[U]) -> ActorRef[U]:
        """Refuse: resolving a ref needs a system to resolve it against."""
        msg = (
            f"cannot resolve {uri!r} in a BehaviorTestKit: a ref is a handle "
            "into a live runtime, and there is none here. Start an ActorSystem "
            "for a test that resolves."
        )
        raise TapioError(msg)

    def dead_letter(
        self,
        message: Message,
        recipient: ActorPath,
        reason: str,
        *,
        detail: str | None = None,
    ) -> None:
        """Record a dead letter. There is no office here to publish to."""
        self.effects.append(DeadLettered(message, recipient, reason, detail))

    def watch(self, ref: ActorRef[Any]) -> None:
        """Record a watch. Nothing here can stop, so nothing is delivered."""
        self.effects.append(Watched(ref, watching=True))

    def unwatch(self, ref: ActorRef[Any]) -> None:
        """Record an unwatch."""
        self.effects.append(Watched(ref, watching=False))

    def __repr__(self) -> str:
        """Render the path and how much has been recorded."""
        return f"_KitContext({str(self._path)!r}, {len(self.effects)} effect(s))"


def deprecated_spawned(name: str, module: str) -> object:
    """Return `SpawnedChild` for its old name, warning that the name is going.

    Args:
        name: The attribute a module was asked for.
        module: That module's name, for the error when it is anything else.

    Returns:
        `SpawnedChild`, when the name asked for was `Spawned`.

    Raises:
        AttributeError: For any other name, as a module does by default.
    """
    if name == "Spawned":
        warnings.warn(
            "tapio.testkit.Spawned is renamed SpawnedChild, so it is not "
            "confused with tapio.Spawned, the reply of a remote spawn. The old "
            "name will be removed in a later release.",
            DeprecationWarning,
            stacklevel=3,
        )
        return SpawnedChild
    msg = f"module {module!r} has no attribute {name!r}"
    raise AttributeError(msg)


if TYPE_CHECKING:
    # Seen by a type checker only, so code still using the old name checks.
    # At runtime the name is served by `__getattr__`, which warns.
    Spawned = SpawnedChild
else:

    def __getattr__(name: str) -> object:
        """Serve the old name of `SpawnedChild`, with a deprecation warning."""
        return deprecated_spawned(name, __name__)
