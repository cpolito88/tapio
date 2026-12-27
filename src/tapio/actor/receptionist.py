"""The receptionist: find actors by the service they offer, not by their path.

An actor that offers a service registers under a typed
[ServiceKey][tapio.actor.receptionist.ServiceKey]. Any actor can then ask for
the current providers of that key, or subscribe and be told each time the set
changes:

```python
PRICING = ServiceKey("pricing", Quote)

ctx.receptionist.tell(Receptionist.register(PRICING, ctx.self_ref))
ctx.receptionist.tell(Receptionist.subscribe(PRICING, ctx.self_ref))
```

Every system runs one receptionist, at `/system/receptionist`. It is an
ordinary actor, so the commands are ordinary messages, and a listing arrives on
the subscriber's mailbox like any other message.

A provider is removed when it stops, through a death watch, so no actor has to
remember to deregister on its way out. A subscriber that stops is forgotten the
same way.

**In a cluster** the listing covers every member. Each node is the only writer
of its own registrations: it sends the whole set to every other member when it
changes, and again on a fixed interval, since a send is at-most-once and a lost
update would otherwise go unrepaired. A node replaces what it holds for a peer
with each newer set it receives. There is nothing to merge, because no two
nodes ever write the same entry. A member that is removed or becomes
unreachable has its providers dropped at once. The cluster drives this from
[tapio.cluster.receptionist][], so a system that never clusters never
sends any of it.

The commands do not cross a link. Each node's actors talk to their own node's
receptionist, the way each node delivers its own cluster events. Only the set
of registrations one receptionist sends another is on the wire.
"""

import types
import typing
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any, Final, Generic, TypeAlias, TypeVar, final, overload

from pydantic import GetCoreSchemaHandler
from pydantic_core import core_schema

from tapio.actor.adapter import AdapterRef
from tapio.actor.behavior import Behavior, Behaviors
from tapio.actor.context import ActorContext
from tapio.actor.ref import ActorRef
from tapio.actor.signals import Signal, Terminated
from tapio.actor.supervision import SupervisorStrategy
from tapio.actor.timers import TimerScheduler
from tapio.errors import (
    MailboxFullError,
    MessageEncodingError,
    MessageTypeError,
    TapioError,
    WatchError,
)
from tapio.logging import runtime_logger
from tapio.message import Message
from tapio.remote.registry import register_message
from tapio.validation import MessageType, normalize_msg_type

__all__ = [
    "RECEPTIONIST_NAME",
    "Deregister",
    "Deregistered",
    "Find",
    "Listing",
    "PeerJoined",
    "PeerLeft",
    "Receptionist",
    "ReceptionistCommand",
    "ReceptionistEntries",
    "Register",
    "Registered",
    "Resync",
    "ServiceKey",
    "Subscribe",
    "Unsubscribe",
    "receptionist",
]

T = TypeVar("T", bound=Message)

RECEPTIONIST_NAME: Final = "receptionist"
"""What the receptionist is called under `/system`."""

_log = runtime_logger("receptionist")


@final
class ServiceKey(Generic[T]):
    """A name for a service, and the message type its providers accept.

    ```python
    PRICING = ServiceKey("pricing", Quote)
    ```

    Two keys are the same key when both the name and the message type are the
    same. So a key named `pricing` for `Quote` and one named `pricing` for
    `Refund` list different providers, and a listing for one is never handed
    to a subscriber of the other. That is what makes the refs in a listing
    safe to use as `ActorRef[T]`.

    Across a cluster a key is matched by its name and by the qualified name of
    its message type, `module.QualName`. The type is compared as text and is
    never imported. So every node must declare the key with the same name and
    with the same class, in the same module.

    Define a key once, at module level, and share it between the providers and
    the actors that look for them.
    """

    __slots__ = ("_msg_type", "_name", "_type_name")

    @overload
    def __init__(self: "ServiceKey[T]", name: str, msg_type: type[T]) -> None: ...

    @overload
    def __init__(
        self: "ServiceKey[Any]", name: str, msg_type: types.UnionType
    ) -> None: ...

    def __init__(self, name: str, msg_type: MessageType) -> None:
        """Name a service and say what its providers accept.

        A type checker reads `T` off a single class. It cannot read it off a
        union, so annotate a key for one:

        ```python
        PRICING: ServiceKey[Quote | Close] = ServiceKey("pricing", Quote | Close)
        ```

        Args:
            name: The service name. Any non-empty string.
            msg_type: What a provider of this service accepts: one `Message`
                subclass, or a union of them.

        Raises:
            ValueError: If the name is empty.
            MessageTypeError: If `msg_type` is not a `Message` subclass or a
                union of them.
        """
        if not name:
            msg = "a service key needs a name, and the empty string is not one"
            raise ValueError(msg)
        resolved = normalize_msg_type(msg_type, origin=f"the service key {name!r}")
        self._name = name
        self._msg_type = resolved
        self._type_name = _type_name(resolved)

    @property
    def name(self) -> str:
        """The service name."""
        return self._name

    @property
    def msg_type(self) -> type[T]:
        """What a provider of this service accepts."""
        return typing.cast("type[T]", self._msg_type)

    @property
    def type_name(self) -> str:
        """The message type as text, which is how another node matches it.

        The qualified name of the class, or of each class in a union, sorted
        and joined with ` | `, so `A | B` and `B | A` give the same text.
        """
        return self._type_name

    def __eq__(self, other: object) -> bool:
        """Equal to a key with the same name and the same message type."""
        if not isinstance(other, ServiceKey):
            return NotImplemented
        return self._name == other._name and self._msg_type == other._msg_type

    def __hash__(self) -> int:
        """Hash by name and message type, so a key works as a dict key."""
        return hash((self._name, self._msg_type))

    def __repr__(self) -> str:
        """Render the name and the message type."""
        return f"ServiceKey({self._name!r}, {self._type_name})"

    @classmethod
    def __get_pydantic_core_schema__(
        cls, source_type: Any, handler: GetCoreSchemaHandler
    ) -> core_schema.CoreSchema:
        """Make a key a legal field on a message, checked by instance only.

        A key never crosses a link, so it needs no serialized form.
        """
        return core_schema.is_instance_schema(cls)


def _type_name(msg_type: object) -> str:
    """Write a declared message type down as text another node can compare."""
    members = (
        typing.get_args(msg_type)
        if isinstance(msg_type, types.UnionType)
        else (msg_type,)
    )
    return " | ".join(
        sorted(f"{member.__module__}.{member.__qualname__}" for member in members)
    )


@final
class Registered(Message):
    """The receptionist's answer to a `Register` that asked for one."""

    key: ServiceKey[Any]
    """The key the service was registered under."""

    service: ActorRef[Any]
    """The service that was registered."""


@final
class Deregistered(Message):
    """The receptionist's answer to a `Deregister` that asked for one."""

    key: ServiceKey[Any]
    """The key the service was removed from."""

    service: ActorRef[Any]
    """The service that was removed."""


@final
class Listing(Message):
    """The providers of one service, as this node's receptionist knows them.

    It is the answer to a `Find`, and what a subscriber is sent each time the
    set changes. Read the refs with
    [instances][tapio.actor.receptionist.Listing.instances], which gives them
    the key's message type.
    """

    key: ServiceKey[Any]
    """The service this listing is for."""

    services: frozenset[ActorRef[Any]]
    """Every provider of the service, on this node and on every member."""

    def is_for(self, key: ServiceKey[Any]) -> bool:
        """Whether this listing is for a key.

        For a subscriber of more than one key, to tell its listings apart.
        """
        return self.key == key

    def instances(self, key: ServiceKey[T]) -> frozenset[ActorRef[T]]:
        """The providers, typed by the key they were registered under.

        Args:
            key: The key this listing is for. Passing it is what gives the
                refs their type.

        Returns:
            The providers.

        Raises:
            ValueError: If the listing is for another key.
        """
        if key != self.key:
            msg = f"this listing is for {self.key!r}, not for {key!r}"
            raise ValueError(msg)
        return typing.cast("frozenset[ActorRef[T]]", self.services)


@final
class Register(Message):
    """Add a provider to a service. Build one with `Receptionist.register`."""

    key: ServiceKey[Any]
    service: ActorRef[Any]
    reply_to: ActorRef[Registered] | None = None


@final
class Deregister(Message):
    """Remove a provider from a service. Build one with `Receptionist.deregister`."""

    key: ServiceKey[Any]
    service: ActorRef[Any]
    reply_to: ActorRef[Deregistered] | None = None


@final
class Find(Message):
    """Ask once for a service's providers. Build one with `Receptionist.find`."""

    key: ServiceKey[Any]
    reply_to: ActorRef[Listing]


@final
class Subscribe(Message):
    """Ask to be told about a service. Build one with `Receptionist.subscribe`."""

    key: ServiceKey[Any]
    subscriber: ActorRef[Listing]


@final
class Unsubscribe(Message):
    """Stop being told about a service. Build one with `Receptionist.unsubscribe`."""

    key: ServiceKey[Any]
    subscriber: ActorRef[Listing]


ReceptionistCommand: TypeAlias = Register | Deregister | Find | Subscribe | Unsubscribe
"""What an application sends a receptionist."""


class Receptionist:
    """Build the commands a receptionist accepts.

    ```python
    ctx.receptionist.tell(Receptionist.register(PRICING, ctx.self_ref))
    ```

    These are functions rather than the message classes, because a function
    can tie the ref to the key. A type checker then rejects a provider that
    does not accept what the key says it does, which a message field typed for
    any key could not.
    """

    @staticmethod
    def register(
        key: ServiceKey[T],
        service: ActorRef[T],
        reply_to: ActorRef[Registered] | None = None,
    ) -> Register:
        """Add a provider to a service.

        The receptionist watches the provider and removes it when it stops. A
        ref it cannot watch, such as a dead-letter ref, is refused with a
        warning and gets no reply, since nothing could ever remove it again.
        Registering a provider twice under one key lists it once.

        Args:
            key: The service.
            service: The provider. A message adapter works, and is removed when
                it is released or the actor that owns it stops. A restart does
                neither, so an actor that makes the adapter in its `setup`
                should release the previous one in `PreRestart`.
            reply_to: Where to send `Registered` once the provider is listed.
                No reply when omitted.

        Returns:
            The command, to tell the receptionist.
        """
        return Register(key=key, service=service, reply_to=reply_to)

    @staticmethod
    def deregister(
        key: ServiceKey[T],
        service: ActorRef[T],
        reply_to: ActorRef[Deregistered] | None = None,
    ) -> Deregister:
        """Remove a provider from a service while it keeps running.

        A provider that stops is removed without this. Harmless if the provider
        was not registered under the key.

        Args:
            key: The service.
            service: The provider.
            reply_to: Where to send `Deregistered` once the provider is gone
                from the listing. No reply when omitted.

        Returns:
            The command, to tell the receptionist.
        """
        return Deregister(key=key, service=service, reply_to=reply_to)

    @staticmethod
    def find(key: ServiceKey[Any], reply_to: ActorRef[Listing]) -> Find:
        """Ask once for the providers of a service.

        ```python
        listing = await system.receptionist.ask(
            lambda reply_to: Receptionist.find(PRICING, reply_to), expect=Listing
        )
        ```

        Args:
            key: The service.
            reply_to: Where to send the `Listing`. It is sent even when there
                are no providers.

        Returns:
            The command, to tell the receptionist.
        """
        return Find(key=key, reply_to=reply_to)

    @staticmethod
    def subscribe(key: ServiceKey[Any], subscriber: ActorRef[Listing]) -> Subscribe:
        """Be told the providers of a service now, and each time they change.

        The first `Listing` is the current one, so a subscriber does not need a
        `Find` as well. After that a listing is sent only when the set of
        providers is different from the last one sent. The receptionist watches
        the subscriber and forgets it when it stops. A message adapter is
        forgotten when it is released or the actor that owns it stops. A
        restart does neither, so an actor that makes the adapter in its `setup`
        should release the previous one in `PreRestart`.

        Subscribing again to the same key sends the current listing again and
        changes nothing else, so an actor that subscribes in its `setup` learns
        the providers after a restart too.

        A subscriber whose mailbox is full under `OverflowStrategy.FAIL` is sent
        the current listing again until it takes it. Under the strategies that
        drop a message the receptionist is not told, so a listing can be lost.

        Args:
            key: The service.
            subscriber: Where to send each `Listing`. It must be an actor on
                this node, since a listing does not cross a link.

        Returns:
            The command, to tell the receptionist.
        """
        return Subscribe(key=key, subscriber=subscriber)

    @staticmethod
    def unsubscribe(key: ServiceKey[Any], subscriber: ActorRef[Listing]) -> Unsubscribe:
        """Stop being told about a service, while the subscriber keeps running.

        A subscriber that stops is forgotten without this. Harmless if it was
        not subscribed.

        Args:
            key: The service.
            subscriber: The subscriber to forget.

        Returns:
            The command, to tell the receptionist.
        """
        return Unsubscribe(key=key, subscriber=subscriber)


@register_message("tapio.receptionist.Entries")
@final
class ReceptionistEntries(Message):
    """Every registration one node holds, sent to the receptionist of another.

    A node sends this shortly after its registrations change, once for a burst
    of changes, to a member that has just joined, and on a fixed interval. The
    receiver replaces what it held for the sender when the version is newer.
    Sending everything rather than a change means a lost frame is repaired by
    the next one, whatever it carries.
    """

    address: str
    """The sender's canonical address, in the form members are named by."""

    uid: int
    """The sender's incarnation uid, so a restarted node is not taken for its
    previous incarnation."""

    version: int
    """Counts the sender's changes. A receiver ignores a version it has seen."""

    services: dict[str, dict[str, tuple[ActorRef[Any], ...]]]
    """The sender's providers, by service name and then by message type name."""

    reply: bool = False
    """Whether the sender asks for the receiver's entries in return. Set when
    it has just learned of the receiver, which may have dropped it before."""


@final
class PeerJoined(Message):
    """The cluster tells its receptionist that a member can be synced with."""

    address: str
    uid: int


@final
class PeerLeft(Message):
    """The cluster tells its receptionist that a member's entries are void."""

    address: str
    uid: int


@final
class Resync(Message):
    """The cluster tells its receptionist to send its entries to every member."""


@final
class _Flush(Message):
    """The receptionist's own timer tells it to send its entries to every member."""


@final
class _Retry(Message):
    """The receptionist's own timer tells it to send missed listings again."""


@final
class _AdapterReleased(Message):
    """An adapter that is a provider or a subscriber was released."""

    ref: ActorRef[Any]


_ReceptionistMessage: TypeAlias = (
    ReceptionistCommand
    | ReceptionistEntries
    | PeerJoined
    | PeerLeft
    | Resync
    | _Flush
    | _Retry
    | _AdapterReleased
)

_FLUSH_TIMER = "flush"

_FLUSH_AFTER = timedelta(milliseconds=50)
"""How long a change waits for others before the peers are told.

Short beside the gossip that spreads membership. Long enough that actors
registering one after another, each waiting for its `Registered`, share a send.
"""

_RETRY_TIMER = "retry"

_RETRY_AFTER = timedelta(milliseconds=200)
"""How long a subscriber whose mailbox was full has before it is tried again.

It is tried until it takes the listing, so this is also how often a subscriber
that never makes room costs one refused send.
"""

_WireServices: TypeAlias = dict[str, dict[str, tuple[ActorRef[Any], ...]]]


@dataclass(slots=True)
class _Peer:
    """Another member, and the providers it last said it holds."""

    uid: int
    ref: ActorRef[ReceptionistEntries]
    version: int = -1
    services: dict[tuple[str, str], frozenset[ActorRef[Any]]] = field(
        default_factory=dict
    )


def receptionist(*, uid: int) -> Behavior[Any]:
    """Build a system's receptionist. The system spawns it at start.

    Args:
        uid: The system's incarnation uid, sent with this node's entries.

    Returns:
        The behavior.
    """
    return _Receptionist(uid).behavior()


class _Receptionist:
    """One node's registrations, its view of every peer's, and who listens."""

    def __init__(self, uid: int) -> None:
        """Start with nothing registered and nobody to sync with."""
        self._uid = uid
        self._address = ""
        self._self_ref: ActorRef[Any] | None = None
        self._local: dict[ServiceKey[Any], set[ActorRef[Any]]] = {}
        self._subscribers: dict[ServiceKey[Any], set[ActorRef[Any]]] = {}
        # What each subscribed key's subscribers were last told. A listing is
        # sent only when the providers differ from this.
        self._published: dict[ServiceKey[Any], frozenset[ActorRef[Any]]] = {}
        # The subscribers whose mailbox was full when they were last sent a
        # listing. They are sent the current one until they take it.
        self._missed: dict[ServiceKey[Any], set[ActorRef[Any]]] = {}
        # The ref each provider or subscriber is watched through: itself, or
        # the actor that owns it when it is an adapter.
        self._watched: dict[ActorRef[Any], ActorRef[Any]] = {}
        self._peers: dict[str, _Peer] = {}
        self._version = 0
        # Whether a `_Flush` is on its way.
        self._flushing = False

    def behavior(self) -> Behavior[Any]:
        """Build the actor.

        It resumes after a tapio error rather than stopping, the way the
        cluster daemon does. Such an error is about one request, and stopping
        over it would forget every registration on the node.
        """

        def with_timers(timers: TimerScheduler[Any]) -> Behavior[Any]:
            def build(ctx: ActorContext[Any]) -> Behavior[Any]:
                self._address = str(ctx.self_ref.address)
                self._self_ref = ctx.self_ref

                async def on_message(
                    ctx: ActorContext[Any], message: Any
                ) -> Behavior[Any]:
                    await self._receive(ctx, timers, message)
                    self._retry_later(timers)
                    return Behaviors.same()

                async def on_signal(
                    ctx: ActorContext[Any], signal: Signal
                ) -> Behavior[Any]:
                    if isinstance(signal, Terminated):
                        self._terminated(timers, signal.ref)
                        self._retry_later(timers)
                    return Behaviors.same()

                return Behaviors.receive(
                    on_message, _ReceptionistMessage, on_signal=on_signal
                )

            return Behaviors.setup(build)

        return Behaviors.supervise(Behaviors.with_timers(with_timers)).on_failure(
            SupervisorStrategy.resume(), on=TapioError
        )

    async def _receive(
        self, ctx: ActorContext[Any], timers: TimerScheduler[Any], message: Any
    ) -> None:
        """Handle one message."""
        match message:
            case Register():
                self._register(ctx, timers, message)
            case Deregister():
                self._deregister(ctx, timers, message)
            case Find():
                self._reply(
                    message.reply_to,
                    Listing(key=message.key, services=self._providers(message.key)),
                )
            case Subscribe():
                self._subscribe(ctx, message)
            case Unsubscribe():
                self._unsubscribe(ctx, message.key, message.subscriber)
            case ReceptionistEntries():
                self._entries(message)
            case PeerJoined():
                await self._peer_joined(ctx, message)
            case PeerLeft():
                self._peer_left(message)
            case Resync():
                self._broadcast()
            case _Flush():
                # Cleared first, so a change made from here on asks for another.
                self._flushing = False
                self._broadcast()
            case _Retry():
                self._send_missed()
            case _AdapterReleased():
                self._adapter_released(ctx, timers, message.ref)

    def _register(
        self, ctx: ActorContext[Any], timers: TimerScheduler[Any], message: Register
    ) -> None:
        """List a provider, watching it so that it is removed when it stops."""
        if not self._watch(ctx, message.service):
            return
        providers = self._local.setdefault(message.key, set())
        if message.service not in providers:
            providers.add(message.service)
            self._changed(timers)
        if message.reply_to is not None:
            self._reply(
                message.reply_to,
                Registered(key=message.key, service=message.service),
            )

    def _deregister(
        self, ctx: ActorContext[Any], timers: TimerScheduler[Any], message: Deregister
    ) -> None:
        """Remove a provider that asked to be removed."""
        providers = self._local.get(message.key)
        if providers is not None and message.service in providers:
            providers.discard(message.service)
            if not providers:
                del self._local[message.key]
            self._release(ctx, message.service)
            self._changed(timers)
        if message.reply_to is not None:
            self._reply(
                message.reply_to,
                Deregistered(key=message.key, service=message.service),
            )

    def _subscribe(self, ctx: ActorContext[Any], message: Subscribe) -> None:
        """Add a subscriber and send it the current listing."""
        subscriber = message.subscriber
        subscribers = self._subscribers.get(message.key, set())
        if subscriber in subscribers:
            # A restarted actor keeps its ref and subscribes again from its
            # `setup`, knowing nothing of what it was told before.
            self._send_listing(subscriber, message.key, self._providers(message.key))
            return
        if not self._watch(ctx, subscriber):
            return
        self._subscribers.setdefault(message.key, set()).add(subscriber)
        current = self._providers(message.key)
        # Every change is published as it happens, so the subscribers already
        # there hold the current listing and only the new one needs it.
        self._published[message.key] = current
        self._send_listing(subscriber, message.key, current)

    def _unsubscribe(
        self, ctx: ActorContext[Any], key: ServiceKey[Any], subscriber: ActorRef[Any]
    ) -> None:
        """Forget one subscriber of one key."""
        subscribers = self._subscribers.get(key)
        if subscribers is None or subscriber not in subscribers:
            return
        subscribers.discard(subscriber)
        self._took(key, subscriber)
        if not subscribers:
            del self._subscribers[key]
            del self._published[key]
        self._release(ctx, subscriber)

    def _terminated(self, timers: TimerScheduler[Any], ref: ActorRef[Any]) -> None:
        """Remove every provider and subscriber that the stopped actor was.

        That is the actor itself and every adapter it owned. The watch ended
        with the signal, so nothing needs unwatching.
        """
        gone = {held for held, watched in self._watched.items() if watched == ref}
        for held in gone:
            del self._watched[held]
        self._drop(timers, gone)

    def _adapter_released(
        self, ctx: ActorContext[Any], timers: TimerScheduler[Any], ref: ActorRef[Any]
    ) -> None:
        """Remove an adapter that was released while its owner keeps running."""
        self._drop(timers, {ref})
        self._release(ctx, ref)

    def _drop(self, timers: TimerScheduler[Any], gone: set[ActorRef[Any]]) -> None:
        """Remove some refs from every key, as providers and as subscribers."""
        changed = False
        for key, providers in list(self._local.items()):
            if providers & gone:
                providers -= gone
                changed = True
                if not providers:
                    del self._local[key]
        for key, subscribers in list(self._subscribers.items()):
            subscribers -= gone
            for ref in gone:
                self._took(key, ref)
            if not subscribers:
                del self._subscribers[key]
                del self._published[key]
        if changed:
            self._changed(timers)

    def _watch(self, ctx: ActorContext[Any], ref: ActorRef[Any]) -> bool:
        """Watch a provider or subscriber, or say why it cannot be watched.

        Returns:
            Whether the ref is now watched.
        """
        watched = ref
        if isinstance(ref, AdapterRef):
            if ref.is_released:
                _log.warning(
                    "the receptionist refused %s: the adapter was released", ref.path
                )
                return False
            watched = ref.owner
        try:
            # Watching twice is harmless, so a ref that is both a provider and
            # a subscriber, or two adapters of one actor, share one watch.
            ctx.watch(watched)
        except WatchError as error:
            _log.warning("the receptionist refused %s: %s", ref.path, error)
            return False
        self._watched[ref] = watched
        if isinstance(ref, AdapterRef):
            ref.notify_on_release(self._tell_of_a_release)
        return True

    def _tell_of_a_release(self, ref: ActorRef[Any]) -> None:
        """Queue the removal of an adapter that was just released."""
        if self._self_ref is not None:
            self._self_ref.tell(_AdapterReleased(ref=ref))

    def _release(self, ctx: ActorContext[Any], ref: ActorRef[Any]) -> None:
        """Drop a ref's watch, unless something still held needs it."""
        if self._held(ref):
            return
        watched = self._watched.pop(ref, None)
        if watched is not None and watched not in self._watched.values():
            ctx.unwatch(watched)

    def _held(self, ref: ActorRef[Any]) -> bool:
        """Whether a ref is still a provider or a subscriber of any key."""
        return any(ref in refs for refs in self._local.values()) or any(
            ref in refs for refs in self._subscribers.values()
        )

    def _providers(self, key: ServiceKey[Any]) -> frozenset[ActorRef[Any]]:
        """Every provider of a key, on this node and on every peer."""
        found = set(self._local.get(key, ()))
        wire_key = (key.name, key.type_name)
        for peer in self._peers.values():
            found.update(peer.services.get(wire_key, ()))
        return frozenset(found)

    def _changed(self, timers: TimerScheduler[Any]) -> None:
        """This node's own registrations changed: tell the peers and listeners.

        Listeners are told now. The peers are told a moment later, once for
        every change made until then. Each send carries everything this node
        holds, so a send per change would make a burst of registrations cost
        its square, and hold up the heartbeats that share the link.
        """
        self._version += 1
        if self._peers and not self._flushing:
            self._flushing = True
            timers.start_single(_FLUSH_TIMER, _Flush(), _FLUSH_AFTER)
        self._publish()

    def _publish(self) -> None:
        """Send each subscribed key's listing to its subscribers, if it changed."""
        for key, subscribers in list(self._subscribers.items()):
            current = self._providers(key)
            if current == self._published.get(key):
                continue
            self._published[key] = current
            for subscriber in list(subscribers):
                self._send_listing(subscriber, key, current)

    def _send_listing(
        self,
        to: ActorRef[Any],
        key: ServiceKey[Any],
        services: frozenset[ActorRef[Any]],
    ) -> None:
        """Send a subscriber a listing, and remember it if its mailbox is full."""
        missed = to in self._missed.get(key, ())
        if self._reply(to, Listing(key=key, services=services), again=missed):
            self._took(key, to)
        else:
            self._missed.setdefault(key, set()).add(to)

    def _took(self, key: ServiceKey[Any], subscriber: ActorRef[Any]) -> None:
        """Stop trying to send a subscriber a listing it missed."""
        missed = self._missed.get(key)
        if missed is not None:
            missed.discard(subscriber)
            if not missed:
                del self._missed[key]

    def _retry_later(self, timers: TimerScheduler[Any]) -> None:
        """Have the missed listings sent again, if there are any."""
        if self._missed and not timers.is_active(_RETRY_TIMER):
            timers.start_single(_RETRY_TIMER, _Retry(), _RETRY_AFTER)

    def _send_missed(self) -> None:
        """Send the current listing to each subscriber that missed one."""
        for key, missed in list(self._missed.items()):
            current = self._providers(key)
            for subscriber in list(missed):
                self._send_listing(subscriber, key, current)

    def _reply(
        self, to: ActorRef[Any], message: Message, *, again: bool = False
    ) -> bool:
        """Send an answer, logging rather than raising if it cannot be taken.

        A recipient that does not accept the answer, or whose mailbox is full,
        is the recipient's problem. Raising here would stop the receptionist
        before it told anyone else.

        Args:
            to: Who asked.
            message: The answer.
            again: Whether a full mailbox was logged for it before, so that
                trying again does not log it each time.

        Returns:
            Whether it is settled. `False` when the mailbox was full, which is
            the one failure that sending again later can get past.
        """
        try:
            to.tell(message)
        except (MessageTypeError, MessageEncodingError) as error:
            _log.warning(
                "the receptionist could not send %s to %s: %s",
                type(message).__name__,
                to.path,
                error,
            )
        except MailboxFullError:
            if not again:
                _log.warning(
                    "%s missed a %s: its mailbox is full",
                    to.path,
                    type(message).__name__,
                )
            return False
        return True

    async def _peer_joined(self, ctx: ActorContext[Any], message: PeerJoined) -> None:
        """Start syncing with a member, and ask it for what it holds."""
        held = self._peers.get(message.address)
        if held is not None and held.uid == message.uid:
            # Told twice about one member, by the replay a new subscription gets
            # and by the live event. What is held for it is still current, so
            # this only asks once more for its entries.
            self._send(held, reply=True)
            return
        ref: ActorRef[ReceptionistEntries] = await ctx.resolve(
            f"{message.address}/system/{RECEPTIONIST_NAME}",
            expect=ReceptionistEntries,
        )
        peer = _Peer(uid=message.uid, ref=ref)
        self._peers[message.address] = peer
        if held is not None:
            # The same address under a new uid is a restart. What the previous
            # incarnation registered went with it.
            self._publish()
        self._send(peer, reply=True)

    def _peer_left(self, message: PeerLeft) -> None:
        """Drop a member's providers, because it left or cannot be heard."""
        held = self._peers.get(message.address)
        if held is None or held.uid != message.uid:
            return
        del self._peers[message.address]
        if held.services:
            self._publish()

    def _entries(self, message: ReceptionistEntries) -> None:
        """Take a peer's registrations, if they are newer than what is held."""
        peer = self._peers.get(message.address)
        if peer is None or peer.uid != message.uid:
            # Not a member this node syncs with yet, or an incarnation that has
            # gone. Its next send, or this node's own once the member joins,
            # brings the entries across.
            _log.debug("ignored receptionist entries from %s", message.address)
            return
        if message.version > peer.version:
            peer.version = message.version
            peer.services = _from_wire(message.services)
            self._publish()
        if message.reply:
            self._send(peer, reply=False)

    def _broadcast(self) -> None:
        """Send this node's registrations to every peer."""
        for peer in self._peers.values():
            self._send(peer, reply=False)

    def _send(self, peer: _Peer, *, reply: bool) -> None:
        """Send this node's registrations to one peer."""
        entries = ReceptionistEntries(
            address=self._address,
            uid=self._uid,
            version=self._version,
            services=_to_wire(self._local.items()),
            reply=reply,
        )
        try:
            peer.ref.tell(entries)
        except TapioError as error:
            _log.warning("could not send receptionist entries: %s", error)

    def __repr__(self) -> str:
        """Render how many keys are held here and how many peers are synced."""
        return f"Receptionist(keys={len(self._local)}, peers={len(self._peers)})"


def _to_wire(
    local: Iterable[tuple[ServiceKey[Any], set[ActorRef[Any]]]],
) -> _WireServices:
    """Group this node's providers by service name, then by message type."""
    services: _WireServices = {}
    for key, providers in local:
        services.setdefault(key.name, {})[key.type_name] = tuple(providers)
    return services


def _from_wire(
    services: _WireServices,
) -> dict[tuple[str, str], frozenset[ActorRef[Any]]]:
    """Index a peer's providers by service name and message type together."""
    return {
        (name, type_name): frozenset(refs)
        for name, by_type in services.items()
        for type_name, refs in by_type.items()
    }
