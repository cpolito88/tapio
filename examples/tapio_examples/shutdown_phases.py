"""Running your own work at named points of a shutdown.

Concepts: `system.on_shutdown`, `ShutdownPhase`, and the order a shutdown runs
in: the phases before the tree, the tree itself, then the phase after it.

A service has work to do on the way down that belongs to no single actor. It
stops taking new orders, lets the orders it already took finish, and closes a
database connection that every actor shared. Each of those is a task added to a
phase. The phases run in a fixed order, so the code that adds a task never has
to know about the code that adds another.

The phases before the tree run while every actor is still alive, so a task
there can still `ask` one. Here the requests-done task asks the order book to
reply once no order is open, and the reply comes when the last one is filled.
`close-resources` runs after the last actor has stopped, which is the safe
moment to close what they all shared.

Every phase races the one `shutdown_timeout` deadline the tree races too. A
task that is still running when it passes is cancelled and logged, and the
shutdown carries on. A task that raises is logged the same way.

What to watch in the output: the intake closes first, the last order finishes
before the order book stops, and the database closes last.

Run it with `uv run python -m tapio_examples.shutdown_phases`.
"""

import asyncio
from datetime import timedelta

from tapio import ActorRef, ActorSystem, Behavior, Behaviors, Message, ShutdownPhase
from tapio.actor import ActorContext, PostStop, Signal, TimerScheduler

__all__ = ["Database", "main"]

FILL_TIME = timedelta(milliseconds=50)
"""How long an order takes to fill, so one is still open when shutdown starts."""


class Order(Message):
    """An order to fill."""

    item: str


class Filled(Message):
    """Sent by the order book's own timer when an order is done."""

    item: str


class Drained(Message):
    """The reply to `Drain`: no order is open any more."""


class Drain(Message):
    """Ask the order book to reply once every open order is filled."""

    reply_to: ActorRef[Drained]


Command = Order | Filled | Drain


class Database:
    """A connection every actor in the service shares, and none of them owns."""

    def __init__(self, lines: list[str]) -> None:
        """Open it.

        Args:
            lines: Where to record what happens.
        """
        self._lines = lines

    async def close(self) -> None:
        """Close it, once nothing can use it any more."""
        self._lines.append("database: closed")


def order_book(lines: list[str]) -> Behavior[Command]:
    """Take orders, fill each one after `FILL_TIME`, and say when none is open."""

    def build(timers: TimerScheduler[Command]) -> Behavior[Command]:
        open_orders: set[str] = set()
        waiting: list[ActorRef[Drained]] = []

        def answer_if_drained() -> None:
            if not open_orders:
                for reply_to in waiting:
                    reply_to.tell(Drained())
                waiting.clear()

        async def on_message(message: Command) -> Behavior[Command]:
            match message:
                case Order(item=item):
                    open_orders.add(item)
                    lines.append(f"orders: took {item}")
                    timers.start_single(item, Filled(item=item), FILL_TIME)
                case Filled(item=item):
                    open_orders.discard(item)
                    lines.append(f"orders: filled {item}")
                    answer_if_drained()
                case Drain(reply_to=reply_to):
                    waiting.append(reply_to)
                    answer_if_drained()
            return Behaviors.same()

        async def on_signal(
            ctx: ActorContext[Command], sig: Signal
        ) -> Behavior[Command]:
            if isinstance(sig, PostStop):
                lines.append("orders: stopped")
            return Behaviors.same()

        return Behaviors.receive_message(on_message, on_signal=on_signal)

    return Behaviors.with_timers(build)


async def main() -> list[str]:
    """Run the example.

    Returns:
        One line per thing that happened, in order.
    """
    lines: list[str] = []
    system = ActorSystem("shop")
    database = Database(lines)
    orders = system.spawn(order_book(lines), name="orders")

    async def stop_accepting() -> None:
        # A real service would close its listening socket here.
        lines.append("intake: closed to new orders")

    async def finish_open_orders() -> None:
        # The order book is still running in this phase, so it can be asked.
        await orders.ask(
            lambda reply_to: Drain(reply_to=reply_to),
            expect=Drained,
            timeout=timedelta(seconds=5),
        )
        lines.append("orders: none left open")

    system.on_shutdown(ShutdownPhase.SERVICE_UNBIND, "stop-accepting", stop_accepting)
    system.on_shutdown(
        ShutdownPhase.SERVICE_REQUESTS_DONE, "finish-open-orders", finish_open_orders
    )
    system.on_shutdown(ShutdownPhase.CLOSE_RESOURCES, "database", database.close)

    orders.tell(Order(item="teapot"))
    await system.terminate()

    for line in lines:
        print(line)
    return lines


if __name__ == "__main__":
    asyncio.run(main())
