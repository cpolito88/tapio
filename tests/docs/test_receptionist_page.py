"""The code on the receptionist docs page, as a test that runs."""

from functools import partial

from tapio import (
    Behavior,
    Behaviors,
    Listing,
    Message,
    Receptionist,
    Registered,
    ServiceKey,
    SupervisorStrategy,
)
from tapio.actor import ActorContext, ActorSystem, AdapterRef
from tapio.actor.signals import PreRestart, Signal
from tests.failures import eventually


class Quote(Message):
    """What a pricing provider accepts."""


class Providers(Message):
    """How many pricing providers there are, in the shop's own protocol."""

    count: int


class Fail(Message):
    """Make the shop raise."""


PRICING = ServiceKey("pricing", Quote)


def count_providers(listing: Listing) -> Providers:
    """Translate a listing into the shop's own protocol."""
    return Providers(count=len(listing.services))


def shop(heard: list[int]) -> Behavior[Providers | Fail]:
    """Follow the pricing providers through an adapter."""

    # --8<-- [start:adapter]
    def build(ctx: ActorContext[Providers | Fail]) -> Behavior[Providers | Fail]:
        listings = ctx.message_adapter(count_providers, msg_type=Listing)
        ctx.receptionist.tell(Receptionist.subscribe(PRICING, listings))

        async def on_signal(
            ctx: ActorContext[Providers | Fail], signal: Signal
        ) -> Behavior[Providers | Fail]:
            if isinstance(signal, PreRestart) and isinstance(listings, AdapterRef):
                listings.release()
            return Behaviors.same()

        # --8<-- [end:adapter]
        async def on_message(
            ctx: ActorContext[Providers | Fail], message: Providers | Fail
        ) -> Behavior[Providers | Fail]:
            if isinstance(message, Fail):
                raise RuntimeError("restart me")
            heard.append(message.count)
            return Behaviors.same()

        return Behaviors.receive(on_message, Providers | Fail, on_signal=on_signal)

    return Behaviors.supervise(Behaviors.setup(build)).on_failure(
        SupervisorStrategy.restart()
    )


def _has_heard(heard: list[int], expected: list[int]) -> bool:
    return heard == expected


async def test_an_actor_that_restarts_is_one_subscriber(system: ActorSystem):
    heard: list[int] = []
    ref = system.spawn(shop(heard), "shop")
    await eventually(lambda: heard == [0])
    for restarts in range(1, 4):
        ref.tell(Fail())
        await eventually(partial(_has_heard, heard, [0] * (restarts + 1)))

    async def on_quote(quote: Quote) -> Behavior[Quote]:
        return Behaviors.same()

    quotes = system.spawn(Behaviors.receive_message(on_quote, msg_type=Quote), "quotes")
    await system.receptionist.ask(
        lambda reply: Receptionist.register(PRICING, quotes, reply), expect=Registered
    )
    await eventually(lambda: 1 in heard)
    # A mark behind anything else the receptionist sent the shop.
    ref.tell(Providers(count=99))
    await eventually(lambda: heard[-1] == 99)

    assert heard == [0, 0, 0, 0, 1, 99]
