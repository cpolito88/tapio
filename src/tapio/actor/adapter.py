"""Message adapters: taking delivery of a protocol you do not own.

An actor's declared message type is a contract, and the delivery-time check
keeps it honest. That creates a problem as soon as two actors written by
different people talk: the service you called replies with *its* reply type,
which is not in your protocol. Widening your own type to admit it is wrong
twice over. It lets anyone send you that message, and it puts a foreign
vocabulary inside your handlers.

An adapter is a ref you hand out instead. It accepts the other protocol's
message, translates it into one of yours, and delivers the result onto your
own user lane. A translated message is therefore ordinary traffic: it queues
where it arrived, it cannot re-enter a running handler, and it is validated
against your declared type.

The translation runs in the owning actor, not in the sender, which is why the
wrapper below exists instead of applying the function at the send site. The
function is the owner's code, so a failure in it is the owner's failure and
becomes a supervision decision, as if the message had been mistranslated
inside a handler. A sender that knows nothing about the adapter must not have
the owner's bug raised into it.
"""

import itertools
from collections.abc import Callable
from typing import TYPE_CHECKING, Annotated, Any, TypeAlias, TypeVar, cast, final

from pydantic import PlainSerializer, PlainValidator

from tapio.actor.dead_letters import Carrier, DeadLetterReason
from tapio.actor.path import ActorPath
from tapio.actor.ref import ActorRef
from tapio.logging import describe_callable
from tapio.message import Message
from tapio.remote.address import Address
from tapio.remote.registry import RefRegistry
from tapio.validation import MessageValidator

if TYPE_CHECKING:
    from tapio.actor.cell import ActorCell

__all__ = ["AdaptedMessage", "AdapterRef", "AdapterRegistry"]

T = TypeVar("T", bound=Message)
U_contra = TypeVar("U_contra", bound=Message, contravariant=True)

Adapt: TypeAlias = Callable[[Any], Message]
"""Translates one protocol's message into the owning actor's own."""


def _carry_adapt(value: object) -> Adapt:
    """Keep a translation function as itself.

    Pydantic has no schema for a callable, and this one is not data. It is the
    owner's code travelling with the message so the cell can apply it at the
    right moment. Validation is a callable check, and the object is passed
    through untouched.
    """
    if callable(value):
        return cast(Adapt, value)
    msg = f"a message adapter carries a callable, not {type(value).__name__}"
    raise ValueError(msg)


AdaptFunction: TypeAlias = Annotated[
    Adapt,
    PlainValidator(_carry_adapt),
    PlainSerializer(describe_callable, return_type=str, when_used="always"),
]
"""The translation an adapted message carries, kept as the function it is.

A function has no data representation, so a dump renders its name instead.
Nothing in the runtime dumps one. This exists so that a `model_dump` on a
wrapper caught mid-flight while debugging prints something instead of raising.
"""


class AdaptedMessage(Carrier):
    """One message on its way through an adapter, not yet translated.

    Internal and short-lived. It exists between the adapter ref that accepted
    a foreign message and the cell that unwraps it on the way into the
    behavior. User code never sees one. A dead letter reports the payload
    rather than this wrapper, because the wrapper is only how the message
    travelled.
    """

    adapt: AdaptFunction
    """What turns it into one of the owner's messages."""

    def translate(self) -> Message:
        """Apply the translation, in the actor that owns it.

        Returns:
            The owner's own message.
        """
        return self.adapt(self.payload)

    def __repr__(self) -> str:
        """Render the payload and the function it is waiting for."""
        return f"AdaptedMessage({self.payload!r}, {describe_callable(self.adapt)})"


class AdapterRef(ActorRef[U_contra]):
    """A ref that translates what it is told and delivers it to one actor.

    Handed out by
    [ActorContext.message_adapter][tapio.actor.context.ActorContext.message_adapter].
    It behaves like any other ref. It never blocks, it is safe to use from any
    thread, and it stays a valid handle after its actor dies. What it cannot
    deliver becomes a dead letter reporting the message the sender sent.

    It is not an actor. It has no mailbox, no cell and no children, so it
    cannot be watched or asked. Watch the actor that owns it instead, which
    [owner][tapio.actor.adapter.AdapterRef.owner] names.

    An adapter lives until its owner stops, or until somebody calls
    [release][tapio.actor.adapter.AdapterRef.release]. Most actors want one
    adapter per foreign protocol, made in `setup`, and never release it.
    `setup` runs again on every restart, though, so that is one adapter per
    incarnation: an actor that restarts often should release the previous
    one in `PreRestart`. An actor that makes one per request wants `release`,
    since otherwise every request leaves an entry in the system's ref registry
    for as long as the actor runs.
    """

    __slots__ = ("_adapt", "_cell", "_on_release", "_released", "_validate")

    def __init__(
        self,
        *,
        cell: "ActorCell[Any]",
        path: ActorPath,
        adapt: Adapt,
        validate: MessageValidator,
    ) -> None:
        """Bind an adapter to the actor it delivers into.

        Args:
            cell: The owning actor.
            path: Where this adapter is addressed, under its owner.
            adapt: Translates an accepted message into the owner's own.
            validate: Checks an arriving message against the type this adapter
                declares it accepts.
        """
        super().__init__(path)
        self._cell = cell
        self._adapt = adapt
        self._validate = validate
        self._released = False
        self._on_release: set[Callable[[AdapterRef[Any]], None]] = set()

    @property
    def owner(self) -> ActorRef[Any]:
        """The actor this adapter delivers into.

        The adapter stops delivering when this actor stops, so this is what to
        watch for someone who holds only the adapter.
        """
        return self._cell.ref

    @property
    def is_released(self) -> bool:
        """Whether this adapter has been released and now delivers nothing."""
        return self._released

    def release(self) -> None:
        """Stop this adapter, without stopping the actor behind it.

        For an actor that hands out an adapter per request rather than one per
        protocol. Each adapter is addressable, so each is an entry in the
        system's ref registry, and nothing releases one on its own: they are
        bound to the actor rather than to an incarnation, which is what keeps
        a restart from turning replies into dead letters. That is the right
        default and the wrong one for a short-lived adapter, so this is the
        way out of it.

        Afterwards the ref stops resolving and what is told to it becomes a
        dead letter, exactly as sending to a stopped actor does. Calling it
        twice is harmless.
        """
        if self._released:
            return
        self._released = True
        # The registries belong to the loop. Changed from another thread, they
        # could be changed while the owner's termination walks them.
        self._on_the_loop(self._finish_release)

    def notify_on_release(self, notify: Callable[["AdapterRef[Any]"], None]) -> None:
        """Have something called when this adapter is released.

        Internal, for the receptionist. An adapter cannot be watched, and
        watching its owner says nothing about a release. Call it on the
        system's loop. Asking twice with one callable calls it once.

        Args:
            notify: Called on the system's loop with this adapter. It is not
                called when the owner stops, which a watch reports.
        """
        self._on_release.add(notify)

    def _finish_release(self) -> None:
        """Leave the ref registry and tell whoever asked. Runs on the loop."""
        self._cell.release_adapter(self.path)
        for notify in self._on_release:
            notify(self)
        self._on_release.clear()

    def _released_letter(self, message: Message) -> None:
        """Account for a message that arrived after the adapter was released.

        Published on the system's loop, whichever thread the send came from.
        Dead-letter subscribers are loop code, and the office's counters are
        not guarded against two threads.
        """
        scheduled = self._on_the_loop(
            self._cell.runtime.dead_letters.publish,
            message,
            self.path,
            DeadLetterReason.ADAPTER_RELEASED,
        )
        if not scheduled:
            # The same last resort a live adapter takes after the loop closed.
            self._cell.log.warning(
                "dead letter: %s sent to a released adapter after the loop closed",
                type(message).__name__,
            )

    def _on_the_loop(self, call: Callable[..., None], *args: Any) -> bool:
        """Run a call on the system's loop: now if on it, soon if not.

        Returns:
            Whether the call ran or was scheduled. `False` when the loop has
            closed: nobody is left to run it, and the system it was for has
            gone with the loop.
        """
        dispatcher = self._cell.runtime.dispatcher
        if dispatcher.is_current():
            call(*args)
            return True
        try:
            dispatcher.call_soon_threadsafe(call, *args)
        except RuntimeError:
            return False
        return True

    @property
    def address(self) -> Address:
        """The canonical address of the system the owning actor runs in.

        An adapter is addressable like the actor behind it. Without this it
        would write itself down with no host, and a peer handed one in a
        `reply_to` would read it as a ref with nowhere to dial.
        """
        return self._cell.runtime.address

    def tell(self, message: U_contra) -> None:
        """Accept a message, to be translated and delivered to the owner.

        The split is the same as any other send. An error about the message
        raises here, on the calling thread, because the sender wrote it.
        Errors about the recipient become dead letters, and so does a
        translation the owner never gets to run.

        The translation does not happen here. It is the owner's code, so it
        runs in the owner. A failure in it is then the owner's supervision
        decision, not an exception in a caller that has never heard of this
        adapter.

        Args:
            message: The message to translate and deliver.

        Raises:
            MessageTypeError: If it does not match the type this adapter
                accepts.
            MailboxFullError: If the owner's mailbox is full under
                `OverflowStrategy.FAIL` and the caller is on the system's loop.
            pydantic.ValidationError: If content validation is on and the
                message does not satisfy its own model.
        """
        self._validate(message)
        if self._released:
            # Checked after validation, so the split holds either way: an
            # error about the message still belongs to whoever wrote it, and
            # a recipient that is gone is still a dead letter.
            self._released_letter(message)
            return
        envelope = AdaptedMessage(payload=message, adapt=self._adapt)
        cell = self._cell
        dispatcher = cell.runtime.dispatcher
        if dispatcher.is_current():
            cell.deliver(envelope)
            return
        try:
            dispatcher.call_soon_threadsafe(cell.deliver_offloop, envelope)
        except RuntimeError:
            cell.log.warning(
                "dead letter: %s sent to an adapter after the loop closed",
                type(message).__name__,
            )

    async def offer(self, message: U_contra) -> None:
        """Accept a message, waiting for the owner's mailbox to have room.

        Args:
            message: The message to translate and deliver.

        Raises:
            MessageTypeError: If it does not match the type this adapter
                accepts.
            RuntimeError: If called off the system's loop, as for any `offer`.
            pydantic.ValidationError: If content validation is on and the
                message does not satisfy its own model.
        """
        self._validate(message)
        if self._released:
            self._released_letter(message)
            return
        cell = self._cell
        if not cell.runtime.dispatcher.is_current():
            msg = (
                f"offer to the adapter at {self.path} must run on the system's "
                "loop; `tell` is the thread-safe send"
            )
            raise RuntimeError(msg)
        await cell.offer(AdaptedMessage(payload=message, adapt=self._adapt))

    def __repr__(self) -> str:
        """Render the adapter, its owner, and what it translates with."""
        return f"AdapterRef({str(self.path)!r}, adapt={describe_callable(self._adapt)})"


@final
class AdapterRegistry:
    """The adapters one actor has handed out, and their entries in the refs.

    An adapter is addressable, so it has a path and an entry in the system's
    ref registry, and that entry is what a ref arriving from a peer resolves
    through. Nothing releases one on its own: an adapter belongs to the actor
    rather than to the incarnation that made it, so it survives a restart and
    is released either by its own `release` or by the actor stopping.

    That makes this the actor's list of registry entries to clean up, which is
    the whole reason it is kept. Holding it here rather than in the cell means
    the termination sequence asks for the cleanup instead of walking the paths
    itself.
    """

    __slots__ = ("_names", "_paths", "_refs")

    def __init__(self, refs: RefRegistry) -> None:
        """Bind the registry to the refs its adapters are registered in.

        Args:
            refs: The live refs of this system, which adapters are added to
                and taken out of.
        """
        self._refs = refs
        self._names = itertools.count(1)
        self._paths: set[ActorPath] = set()

    @property
    def paths(self) -> tuple[ActorPath, ...]:
        """The adapters this actor currently has registered."""
        return tuple(self._paths)

    def next_name(self) -> str:
        """Return the name for the next adapter, unique within this actor."""
        return f"$adapter-{next(self._names)}"

    def register(self, ref: ActorRef[Any]) -> None:
        """Put an adapter in the refs, and keep it for the cleanup.

        Args:
            ref: The adapter, already built and named.
        """
        self._refs.register(ref)
        self._paths.add(ref.path)

    def release(self, path: ActorPath) -> None:
        """Take one adapter out of the refs, leaving the actor running.

        Releasing one that is not this actor's, or one that has already gone,
        does nothing, so the call is idempotent from either side.

        Args:
            path: The adapter's path.
        """
        if path in self._paths:
            self._paths.discard(path)
            self._refs.deregister(path)

    def release_all(self) -> None:
        """Take every adapter out of the refs, because the actor is stopping.

        An entry left behind would let a stale ref address whoever holds that
        path next.
        """
        for path in self._paths:
            self._refs.deregister(path)
        self._paths.clear()
