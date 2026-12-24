"""At-least-once delivery with deduplication, built on an at-most-once link.

Concepts: an idempotency key on each command and a receiver that records the
keys it has applied, sequence numbers with an acknowledgement and a resend
after a timeout, and what an unacknowledged command waits for while the peer is
unreachable or restarting.

A link loses a frame without telling anyone, and tapio does not resend it,
because only the application knows which of its messages are safe to repeat.
This example is the application saying so. An outbox numbers each charge it
sends to a ledger on another node, keeps it until the ledger acknowledges that
number, and sends it again while no acknowledgement has arrived. The ledger may
therefore receive a charge more than once, so every charge carries a key, and
the ledger applies a key once and answers a repeat from its record.

The record lives in a store that outlives the ledger process, the way a
database would. That is what lets a charge be resent to a ledger that restarted
and still be applied once. A record kept in the actor's memory would be lost
with the process, and a resend would then be applied twice.

The two systems run in this one process on loopback ports the OS picks, so the
example needs no orchestration and no second machine.

What to watch in the output: the balance. Four charges of 10, 20, 30 and 40
end at 100, although the outbox sent some of them several times.

Run it with `uv run python -m tapio_examples.reliable_delivery`.
"""

import asyncio
from dataclasses import dataclass, field
from datetime import timedelta

from tapio import (
    ActorSystem,
    Behavior,
    Behaviors,
    Message,
    PeerUnreachable,
    RemoteSettings,
    Signal,
    TapioSettings,
    Terminated,
    register_message,
)
from tapio.actor import ActorContext, ActorRef, TimerScheduler
from tapio.remote.address import format_ref
from tapio.testkit import link_faults

__all__ = [
    "Ack",
    "Acked",
    "Charge",
    "LostLedger",
    "Resend",
    "Retarget",
    "Send",
    "Store",
    "ledger",
    "main",
    "outbox",
]

RESEND_AFTER = timedelta(milliseconds=100)
"""How long the outbox waits for an acknowledgement before sending again."""


# --8<-- [start:messages]
@register_message()
class Ack(Message):
    """The ledger saying that a charge is applied, and what it left behind."""

    seq: int
    """The sequence number of the charge this acknowledges."""

    key: str
    """The charge's idempotency key, for the output."""

    balance: int
    """The balance right after the charge was applied."""


@register_message()
class Charge(Message):
    """A command to the ledger, and the two numbers that make it safe to resend.

    The key and the sequence number do different jobs. The key names the
    charge itself, so the ledger can tell a repeat from a new charge. The
    sequence number names one send from this outbox, so the acknowledgement
    can say which send it answers.
    """

    key: str
    amount: int
    seq: int
    reply_to: ActorRef[Ack]


class Send(Message):
    """Ask the outbox to deliver a charge."""

    key: str
    amount: int


class Resend(Message):
    """The outbox's own timer: a charge has waited too long for its ack."""

    seq: int


class Retarget(Message):
    """Give the outbox a ledger to send to, after it lost the last one."""

    ledger: ActorRef[Charge]


Outbox = Send | Resend | Retarget | Ack
# --8<-- [end:messages]


@dataclass(frozen=True)
class Acked:
    """The outbox reporting that a charge was acknowledged."""

    key: str
    balance: int
    resends: int


@dataclass(frozen=True)
class LostLedger:
    """The outbox reporting that its ledger is gone, and what is still unacked."""

    pending: tuple[str, ...]


# --8<-- [start:receiver]
@dataclass
class Store:
    """What the ledger keeps, standing in for a database.

    It is passed to each ledger process rather than built inside one, so it
    outlives a restart. The balance and the record of applied keys are updated
    together, which a real database would do in one transaction: a charge that
    changed the balance without its key being recorded would be applied again
    when it was resent.
    """

    balance: int = 0
    applied: dict[str, int] = field(default_factory=dict)
    """Each applied key, and the balance right after it."""

    repeats: int = 0
    """How many charges arrived again after they had been applied."""

    write_delay: float = 0.0
    """Seconds each write takes, so the example can make the store slow."""


def ledger(store: Store) -> Behavior[Charge]:
    """Build the receiver, which applies each charge key once.

    Args:
        store: Where the balance and the applied keys are kept.

    Returns:
        The behavior to spawn.
    """

    async def on_charge(message: Charge) -> Behavior[Charge]:
        balance = store.applied.get(message.key)
        if balance is None:
            if store.write_delay:
                await asyncio.sleep(store.write_delay)
            store.balance += message.amount
            store.applied[message.key] = store.balance
            balance = store.balance
        else:
            # A repeat is answered with the result the first copy produced,
            # so the sender gets the same answer whichever copy it hears.
            store.repeats += 1
        message.reply_to.tell(Ack(seq=message.seq, key=message.key, balance=balance))
        return Behaviors.same()

    return Behaviors.receive_message(on_charge, msg_type=Charge)


# --8<-- [end:receiver]


# --8<-- [start:sender]
def outbox(
    target: ActorRef[Charge], reports: "asyncio.Queue[Acked | LostLedger]"
) -> Behavior[Outbox]:
    """Build the sender, which keeps each charge until it is acknowledged.

    Args:
        target: The ledger to send to first.
        reports: Where the outbox says what happened, for `main` to wait on.

    Returns:
        The behavior to spawn.
    """

    def build(timers: TimerScheduler[Outbox]) -> Behavior[Outbox]:
        def setup(ctx: ActorContext[Outbox]) -> Behavior[Outbox]:
            current: ActorRef[Charge] | None = target
            pending: dict[int, Charge] = {}
            resends: dict[int, int] = {}
            next_seq = 1
            ctx.watch(target)

            def transmit(seq: int) -> None:
                if current is None:
                    return
                current.tell(pending[seq])
                timers.start_fixed_delay(f"resend-{seq}", Resend(seq=seq), RESEND_AFTER)

            async def on_message(message: Outbox) -> Behavior[Outbox]:
                nonlocal current, next_seq
                match message:
                    case Send(key=key, amount=amount):
                        seq, next_seq = next_seq, next_seq + 1
                        pending[seq] = Charge(
                            key=key, amount=amount, seq=seq, reply_to=ctx.self_ref
                        )
                        resends[seq] = 0
                        transmit(seq)
                    case Resend(seq=seq) if seq in pending and current is not None:
                        resends[seq] += 1
                        current.tell(pending[seq])
                    case Ack(seq=seq) if seq in pending:
                        del pending[seq]
                        timers.cancel(f"resend-{seq}")
                        reports.put_nowait(
                            Acked(
                                key=message.key,
                                balance=message.balance,
                                resends=resends.pop(seq),
                            )
                        )
                    case Retarget(ledger=found):
                        current = found
                        ctx.watch(found)
                        for seq in sorted(pending):
                            resends[seq] += 1
                            transmit(seq)
                    case _:
                        # A late ack for a charge already acknowledged, or a
                        # resend tick that lost its race with the ack.
                        pass
                return Behaviors.same()

            async def on_signal(
                ctx: ActorContext[Outbox], signal: Signal
            ) -> Behavior[Outbox]:
                nonlocal current
                if isinstance(signal, Terminated):
                    # Resending to a ledger that is gone only makes dead
                    # letters. The charges stay pending: nobody knows whether
                    # the ledger applied them, and the keys make it safe to
                    # send them again once there is a ledger to send to.
                    current = None
                    timers.cancel_all()
                    reports.put_nowait(
                        LostLedger(pending=tuple(c.key for c in pending.values()))
                    )
                return Behaviors.same()

            return Behaviors.receive_message(
                on_message, msg_type=Outbox, on_signal=on_signal
            )

        return Behaviors.setup(setup)

    return Behaviors.with_timers(build)


# --8<-- [end:sender]


def node(port: int) -> TapioSettings:
    """Settings for one node, with a short silence window so the example is quick.

    Args:
        port: Where to listen. `0` lets the OS pick.

    Returns:
        The settings.
    """
    return TapioSettings(
        remote=RemoteSettings(
            bind_port=port,
            heartbeat_interval=timedelta(milliseconds=50),
            unreachable_after=timedelta(milliseconds=500),
            handshake_timeout=timedelta(milliseconds=400),
        )
    )


async def acked(reports: "asyncio.Queue[Acked | LostLedger]") -> Acked:
    """Wait for the next acknowledgement the outbox reports.

    Args:
        reports: The outbox's reports.

    Returns:
        The acknowledgement.
    """
    report = await reports.get()
    if not isinstance(report, Acked):
        msg = f"expected an ack, and the outbox reported {report}"
        raise TypeError(msg)
    return report


async def lost(reports: "asyncio.Queue[Acked | LostLedger]") -> LostLedger:
    """Wait for the outbox to report that it lost its ledger.

    Args:
        reports: The outbox's reports.

    Returns:
        The report, with what was still unacknowledged.
    """
    report = await reports.get()
    if not isinstance(report, LostLedger):
        msg = f"expected the ledger to be lost, and the outbox reported {report}"
        raise TypeError(msg)
    return report


async def main() -> list[str]:
    """Run the example.

    Returns:
        The lines it wrote, in the order it wrote them.
    """
    lines: list[str] = []
    store = Store()
    reports: asyncio.Queue[Acked | LostLedger] = asyncio.Queue()
    orders = ActorSystem("orders", node(0))
    ledgers = [ActorSystem("ledger", node(0))]
    try:
        books = ledgers[0]
        orders_faults, books_faults = link_faults(orders), link_faults(books)
        here = books.spawn(ledger(store), "ledger")
        there = await orders.resolve(
            format_ref(books.address, here.path), expect=Charge
        )
        box = orders.spawn(outbox(there, reports), "outbox")

        # 1. The plain case: one send, one ack.
        box.tell(Send(key="charge-1", amount=10))
        first = await acked(reports)
        lines.append(f"orders: {first.key} acked, balance {first.balance}")

        # --8<-- [start:slow]
        # 2. A slow write. The ack is late, so the outbox resends a charge the
        # ledger is already applying, and the key turns the repeat into a no-op.
        store.write_delay = 0.3
        box.tell(Send(key="charge-2", amount=20))
        second = await acked(reports)
        store.write_delay = 0.0
        how = "after resending it" if second.resends else "on the first send"
        lines.append(f"orders: {second.key} acked {how}, balance {second.balance}")
        lines.append(
            f"ledger: balance {store.balance}, so {second.key} was applied once "
            "however many copies arrived"
        )
        # --8<-- [end:slow]

        # --8<-- [start:partition]
        # 3. A partition. Every copy of the charge is lost, the silence window
        # runs out, and both sides quarantine. The outbox keeps the charge.
        books_gave_up = asyncio.Event()

        def on_unreachable(event: PeerUnreachable) -> None:
            if event.quarantined:
                books_gave_up.set()

        with books.events.subscribe(PeerUnreachable, on_unreachable):
            orders_faults.partition()
            books_faults.partition()
            box.tell(Send(key="charge-3", amount=30))
            gone = await lost(reports)
            await books_gave_up.wait()
        lines.append(
            f"orders: lost the ledger with {', '.join(gone.pending)} unacked, "
            "holding it"
        )
        orders_faults.heal()
        books_faults.heal()
        books.remote.clear_quarantine(orders.address)  # type: ignore[union-attr]
        await orders.remote.reconnect(books.address)  # type: ignore[union-attr]
        box.tell(Retarget(ledger=there))
        third = await acked(reports)
        lines.append(
            f"orders: reconnected and resent {third.key}, balance {third.balance}"
        )
        # --8<-- [end:partition]

        # --8<-- [start:restart]
        # 4. The ledger restarts at the same address. It is a new incarnation,
        # so the old ref reaches nothing there and the outbox needs a new one.
        port = books.address.port
        if port is None:
            msg = "the ledger has remoting switched off, so it has no port"
            raise RuntimeError(msg)
        await books.terminate()
        await lost(reports)
        box.tell(Send(key="charge-4", amount=40))
        lines.append(
            "orders: the ledger stopped, and charge-4 is held until it is back"
        )

        books = ActorSystem("ledger", node(port))
        ledgers.append(books)
        here = books.spawn(ledger(store), "ledger")
        renewed = await orders.resolve(
            format_ref(books.address, here.path), expect=Charge
        )
        if renewed.path.uid != there.path.uid:
            lines.append("ledger: back at the same address, as a new incarnation")
        box.tell(Retarget(ledger=renewed))
        fourth = await acked(reports)
        lines.append(
            f"orders: resent {fourth.key} to the new ledger, balance {fourth.balance}"
        )
        lines.append(
            f"ledger: {len(store.applied)} charges, each applied once, "
            f"balance {store.balance}"
        )
        # --8<-- [end:restart]
    finally:
        for system in ledgers:
            await system.terminate()
        await orders.terminate()

    for line in lines:
        print(line)
    return lines


if __name__ == "__main__":
    asyncio.run(main())
