"""Dead letters: the one place a message goes when it cannot be delivered.

An `ActorRef` stays a valid handle after its actor dies, so `tell` has to stay
total: it cannot raise about a recipient the sender has no way to check
without racing. The cost is messages with nowhere to go, and the answer is to
account for every one of them rather than drop them silently.

The office is a system-wide sink with two outputs. It publishes to
subscribers, which is what makes an absence testable, and it logs with a
throttle, since a dead actor behind a hot send loop would otherwise drown the
log.
"""

import time
from collections.abc import Callable, Iterator
from datetime import timedelta
from typing import Annotated, Any, NoReturn, TypeAlias

from pydantic import PlainValidator, SerializeAsAny

from tapio.actor.events import Subscription
from tapio.actor.path import ActorPath
from tapio.actor.ref import ActorRef
from tapio.errors import AskTargetTerminated, AskTargetUnreachable
from tapio.logging import runtime_logger
from tapio.message import Message
from tapio.remote.address import Address

__all__ = [
    "CarriedMessage",
    "Carrier",
    "DeadLetter",
    "DeadLetterOffice",
    "DeadLetterReason",
    "DeadLetterRef",
    "RuntimeMessage",
    "Subscription",
]

_log = runtime_logger("dead-letters")


def _carry(value: object) -> Message:
    """Keep an undelivered message exactly as it was sent.

    A field annotated with the `Message` base class cannot be validated the
    normal way. `Message` sets `revalidate_instances="always"`, so Pydantic
    would rebuild the payload as a bare `Message` and drop every field of the
    actual subclass. A dead letter that has lost the message it reports is
    useless, so validation here is an is-instance check and the object is
    passed through untouched.
    """
    if isinstance(value, Message):
        return value
    msg = f"a dead letter carries a Message, not {type(value).__name__}"
    raise ValueError(msg)


CarriedMessage: TypeAlias = SerializeAsAny[Annotated[Message, PlainValidator(_carry)]]
"""An undelivered message, kept as itself.

`SerializeAsAny` is the other half of `_carry`: without it a dump would emit
only the base class's fields, which for `Message` is none of them.
"""


class Carrier(Message):
    """A message on its way somewhere, wrapped in how it is travelling.

    An adapter's wrapper and an association's outbound frame are both one of
    these. They are internal, short-lived, and never written by a user. They
    share a base class so that a dead letter reports the payload. How a
    message travelled is a runtime detail, and a subscriber matching on
    message types should not have to know about it.
    """

    payload: "CarriedMessage"
    """The message its sender actually sent."""

    def account(
        self, office: "DeadLetterOffice", holder: ActorPath, reason: str
    ) -> None:
        """Publish this message as a dead letter, because its holder stopped.

        The default names the actor that was holding it as the recipient. A
        carrier that knows better, such as a frame queued for a peer, says
        where the message was really going instead.

        Args:
            office: Where dead letters are published.
            holder: The stopped actor whose mailbox still held it.
            reason: Why the holder says it went nowhere.
        """
        office.publish(self.payload, holder, reason)


class RuntimeMessage(Message):
    """A message the runtime sends to one of its own actors.

    A link's heartbeat tick and its request to close are examples. No
    application code sent one, so nobody is owed an account of it. One left
    in a stopped actor's mailbox is dropped rather than published as a dead
    letter, where it would only be noise to a subscriber.
    """


class DeadLetterReason:
    """Why a message could not be delivered.

    A namespace of string constants rather than an enum, on purpose. The set
    grows as features land, so a subscriber that treated it as closed would
    break on every release. Match the ones you care about and let the rest
    fall through.
    """

    RECIPIENT_TERMINATED = "recipient-terminated"
    """The target actor had already stopped."""

    SYSTEM_TERMINATED = "system-terminated"
    """The whole system had shut down before the message was enqueued."""

    ASK_SETTLED = "ask-settled"
    """A reply arrived for an ask that was already over. The ask had timed out,
    been answered, been cancelled, or lost its target, so nobody was left to
    read the reply."""

    STASH_DISCARDED = "stash-discarded"
    """A message was still stashed when its actor restarted or stopped. A
    restart clears the stash, since messages held by the state that just failed
    are not the new state's to answer, and a stop leaves nobody to replay
    them."""

    MAILBOX_FULL = "mailbox-full"
    """A bounded mailbox was at capacity and its overflow strategy discarded
    this message. Which message that is depends on the strategy: the arriving
    one under `DROP_NEW`, the oldest queued one under `DROP_OLDEST`."""

    ADAPTER_RELEASED = "adapter-released"
    """The message reached an adapter its owner had released. The actor behind
    it may well be running: what is gone is the translation, so there is
    nothing to turn the message into and nobody expecting it."""

    UNKNOWN_RECIPIENT = "unknown-recipient"
    """No live actor answers to that path and incarnation uid. Either nothing
    was ever there, or the ref is stale: the actor it named has stopped, and
    whoever occupies that path now is a stranger to the sender."""

    UNKNOWN_MESSAGE_TYPE = "unknown-message-type"
    """A frame named a type key this system has not registered. Nothing is
    imported to find out what it might have meant."""

    WRONG_MESSAGE_TYPE = "wrong-message-type"
    """The recipient does not accept this type of message. For a frame from a
    peer, the sender's declaration and the recipient's real protocol are
    independently deployed, so this is the check that can be trusted. A group
    router reports it too, for a routee that accepts less than the router."""

    MALFORMED_FRAME = "malformed-frame"
    """A frame was not readable: not JSON, not a version this system speaks, or
    a payload that failed validation."""

    NOT_ENCODABLE = "not-encodable"
    """A router picked an actor on another node for a message that cannot be
    written to a frame, because its type is not registered or a field has no
    JSON form. An ordinary sender gets this as a `MessageEncodingError`."""

    FRAME_TOO_LARGE = "frame-too-large"
    """A frame exceeded the configured size limit and was refused."""

    NO_ASSOCIATION = "no-association"
    """A ref addressed another system that this one has no link to."""

    OUTBOUND_BUFFER_FULL = "outbound-buffer-full"
    """An association was holding all the frames it will hold for a peer that
    is not reading. Backpressure against a socket, and deliberately not
    backpressure from the receiving actor: nothing in a fire-and-forget wire
    protocol can offer the latter."""

    QUARANTINED = "quarantined"
    """The peer was declared unreachable and its address is frozen. Nothing is
    sent there and nothing is dialled until `remote.reconnect` says so, because
    silently re-associating after a false alarm would leave two nodes with
    contradictory beliefs and no way to notice."""

    LINK_FAILED = "link-failed"
    """The link to the peer failed while the message was on it or queued for
    it. At-most-once means exactly this: a message written to a socket that
    then died may or may not have been processed."""


class DeadLetter(Message):
    """One message that was sent and never delivered."""

    message: CarriedMessage
    """The undelivered message itself, the same object the sender passed."""

    recipient: str
    """The path of the actor it was addressed to."""

    reason: str
    """One of the `DeadLetterReason` constants."""

    peer: str | None = None
    """The address involved, when a remote link was. Carried as a field rather
    than folded into `reason` so a subscriber can tell "this actor is gone"
    from "that node is gone" without parsing a string."""

    detail: str | None = None
    """The specifics, when the reason alone does not carry them: the type key
    nobody registered, the two types that did not match, the size that was
    refused."""


_LOGGED_DETAIL = 500
"""How many characters of a detail the log shows. A subscriber gets all of it."""


def _specifics(event: DeadLetter) -> str:
    """Render the peer and the detail for the log, when there are any.

    The detail can quote what a peer sent, so it is escaped to stay on one
    line, and cut because a frame can be large.
    """
    text = f", peer {event.peer}" if event.peer is not None else ""
    if event.detail is not None:
        detail = event.detail
        if len(detail) > _LOGGED_DETAIL:
            detail = f"{detail[:_LOGGED_DETAIL]}..."
        text += f", detail {detail!r}"
    return text


class DeadLetterOffice:
    """The system-wide sink for undeliverable messages.

    Subscribers see every dead letter, except one that a subscriber caused
    while it was being told of another. That one is counted and logged only.
    The log gets the first few in full and
    periodic summaries after that, so a hot send loop to a stopped actor costs
    a bounded number of log records instead of one per message.
    """

    __slots__ = (
        "_clock",
        "_last_summary",
        "_log_first",
        "_logged",
        "_next_token",
        "_subscribers",
        "_summary_interval",
        "_suppressed",
        "_telling",
        "_total",
    )

    def __init__(
        self,
        *,
        log_first: int,
        summary_interval: float,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        """Create an office.

        Args:
            log_first: How many dead letters to log in full before throttling.
            summary_interval: Seconds between summaries once throttled.
            clock: Monotonic time source, injected so tests need no sleeping.
        """
        self._log_first = log_first
        self._summary_interval = summary_interval
        self._clock = clock
        self._subscribers: dict[int, Callable[[DeadLetter], None]] = {}
        self._next_token = 0
        self._total = 0
        self._logged = 0
        self._suppressed = 0
        # Whether the subscribers are being told of a letter right now.
        self._telling = False
        self._last_summary = clock()

    @property
    def total(self) -> int:
        """How many dead letters this office has handled."""
        return self._total

    def subscribe(self, handler: Callable[[DeadLetter], None]) -> Subscription:
        """Register a handler to receive every dead letter.

        An actor's `tell` works as a handler. If that actor stops, or its
        mailbox is full, telling it makes a dead letter in turn. No subscriber
        is told of a letter made that way, or each would make another one.

        Args:
            handler: Called with each `DeadLetter`. An exception raised here
                is logged and swallowed. One bad subscriber must not stop the
                others, or fail the send that produced the event.

        Returns:
            A handle for unsubscribing, usable as a context manager.
        """
        token = self._next_token
        self._next_token += 1
        self._subscribers[token] = handler

        def cancel() -> None:
            self._subscribers.pop(token, None)

        return Subscription(cancel)

    def publish(
        self,
        message: Message,
        recipient: ActorPath,
        reason: str,
        *,
        peer: Address | None = None,
        detail: str | None = None,
    ) -> None:
        """Record an undeliverable message and tell everyone who asked.

        Args:
            message: The message that was not delivered.
            recipient: Where it was addressed.
            reason: One of the `DeadLetterReason` constants.
            peer: The remote address involved, when one was.
            detail: The specifics the reason alone does not carry.
        """
        self._total += 1
        event = DeadLetter(
            message=message,
            recipient=str(recipient),
            reason=reason,
            peer=str(peer) if peer is not None else None,
            detail=detail,
        )
        if not self._telling:
            self._telling = True
            try:
                self._tell_subscribers(event)
            finally:
                self._telling = False
        self._log_throttled(event)

    def _tell_subscribers(self, event: DeadLetter) -> None:
        """Call every subscriber, whatever the ones before it did."""
        for handler in list(self._subscribers.values()):
            try:
                handler(event)
            except Exception:
                _log.exception("a dead letter subscriber raised; continuing")

    def _log_throttled(self, event: DeadLetter) -> None:
        """Log the first few in full, then one summary per interval."""
        if self._logged < self._log_first:
            self._logged += 1
            _log.warning(
                "dead letter: %s to %s (%s)%s",
                type(event.message).__name__,
                event.recipient,
                event.reason,
                _specifics(event),
            )
            return

        self._suppressed += 1
        now = self._clock()
        if now - self._last_summary < self._summary_interval:
            return
        _log.warning(
            "dead letters: %d more in the last %.0fs, %d in total",
            self._suppressed,
            now - self._last_summary,
            self._total,
        )
        self._suppressed = 0
        self._last_summary = now

    def __iter__(self) -> Iterator[Callable[[DeadLetter], None]]:
        """Iterate the current subscribers, for tests to check."""
        return iter(list(self._subscribers.values()))

    def __repr__(self) -> str:
        """Show the running totals."""
        return (
            f"DeadLetterOffice(total={self._total}, "
            f"subscribers={len(self._subscribers)})"
        )


class DeadLetterRef(ActorRef[Any]):
    """A ref that accepts anything and delivers none of it.

    This is what resolving an address gives when there is nothing behind it:
    an actor that has stopped, an incarnation whose uid is retired, or a
    system this one has no link to. Resolution has to return something that
    can be told messages, because `tell` is total and a ref is a handle rather
    than a claim that the target is alive.

    An ask is different, because its caller is waiting for a reply. It fails
    at once, with the error an ask through the live ref would have raised.
    """

    __slots__ = ("_dead_letters", "_home", "_peer", "_reason")

    def __init__(
        self,
        path: ActorPath,
        *,
        dead_letters: DeadLetterOffice,
        reason: str,
        peer: Address | None = None,
        home: Address | None = None,
    ) -> None:
        """Bind a dead-letter target to the office that will hear about it.

        Args:
            path: The path that was asked for.
            dead_letters: Where what is told to this ref is accounted for.
            reason: One of the `DeadLetterReason` constants.
            peer: The address involved, when a remote one was.
            home: The canonical address of the system that resolved the
                path, when the path is that system's own. It is what the
                live ref at this path wrote itself down with, so a ref to a
                stopped actor still equals the one handed out while it ran.
        """
        super().__init__(path)
        self._dead_letters = dead_letters
        self._reason = reason
        self._peer = peer
        self._home = home

    @property
    def address(self) -> Address:
        """The address that was asked for, reachable or not."""
        if self._peer is not None:
            return self._peer
        if self._home is not None:
            return self._home
        return super().address

    def tell(self, message: Message) -> None:
        """Account for a message that had nowhere to go.

        Args:
            message: The undelivered message.
        """
        self._dead_letters.publish(message, self.path, self._reason, peer=self._peer)

    async def offer(self, message: Message) -> None:
        """Account for a message, since there is no capacity to wait for.

        Args:
            message: The undelivered message.
        """
        self.tell(message)

    async def ask(
        self,
        make: Callable[[ActorRef[Any]], Message],
        *,
        expect: type[Message],
        timeout: timedelta | None = None,  # noqa: ASYNC109 - the ask deadline
    ) -> NoReturn:
        """Fail at once, because nothing here can reply.

        No request is built, so there is no dead letter either. The caller
        holds the error, and an ask to a stopped actor through its own ref
        behaves the same way.

        Args:
            make: Builds the request. Never called.
            expect: The reply type, which only a reply would be checked
                against.
            timeout: How long to wait. Not used, since there is no wait.

        Raises:
            AskTargetTerminated: If the path is one of this system's own. No
                live actor answers to it.
            AskTargetUnreachable: If the path is on another system. There is
                no link to it, so the actor may well be running.
        """
        if self._peer is None:
            msg = f"{self.path} cannot answer an ask: no live actor is there"
            raise AskTargetTerminated(msg)
        msg = (
            f"{self.path} cannot answer an ask: this system has no link to {self._peer}"
        )
        raise AskTargetUnreachable(msg)
