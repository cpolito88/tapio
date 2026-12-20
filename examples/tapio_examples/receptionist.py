"""Finding actors by the service they offer, instead of passing refs around.

Concepts: `ServiceKey`, `Receptionist.register`, `Receptionist.subscribe`, and a
provider that stops dropping out of the listing on its own.

Every system runs a receptionist. An actor that offers a service registers
itself under a key, which names the service and the message type it accepts.
Any other actor can then ask the receptionist who provides that service, or
subscribe and be told each time the answer changes. Nobody has to hand a ref to
anybody, and nobody has to know a path.

The receptionist watches every provider, so a provider that stops is removed
without deregistering. That is the same death watch the `death_watch` example
uses, done once, in the receptionist, for everyone.

What to watch in the output: the shop is told about each provider as it
registers, then told again when one of them stops. Nothing told the shop to
look, and nothing told the receptionist the provider had gone.

Run it with `uv run python -m tapio_examples.receptionist`.
"""

import asyncio

from tapio import (
    ActorSystem,
    Behavior,
    Behaviors,
    Listing,
    Message,
    Receptionist,
    ServiceKey,
)
from tapio.actor import ActorContext, ActorRef

__all__ = ["PRICING", "Close", "Price", "Quote", "main"]


class Price(Message):
    """A provider's answer to a quote."""

    cents: int


class Quote(Message):
    """Ask a pricing provider for a price."""

    sku: str
    reply_to: ActorRef[Price]


class Close(Message):
    """Ask a pricing provider to stop."""


PRICING: ServiceKey[Quote | Close] = ServiceKey("pricing", Quote | Close)
"""The pricing service: its name, and what its providers accept."""


def pricing(cents: int) -> Behavior[Quote | Close]:
    """A provider that registers itself, and quotes the same price for anything."""

    def build(ctx: ActorContext[Quote | Close]) -> Behavior[Quote | Close]:
        ctx.receptionist.tell(Receptionist.register(PRICING, ctx.self_ref))

        async def on_message(message: Quote | Close) -> Behavior[Quote | Close]:
            match message:
                case Quote(reply_to=reply_to):
                    reply_to.tell(Price(cents=cents))
                case Close():
                    return Behaviors.stopped()
            return Behaviors.same()

        return Behaviors.receive_message(on_message)

    return Behaviors.setup(build)


def shop(seen: "asyncio.Queue[int]") -> Behavior[Listing]:
    """An actor that subscribes to the pricing service and counts its providers."""

    def build(ctx: ActorContext[Listing]) -> Behavior[Listing]:
        ctx.receptionist.tell(Receptionist.subscribe(PRICING, ctx.self_ref))

        async def on_listing(listing: Listing) -> Behavior[Listing]:
            seen.put_nowait(len(listing.instances(PRICING)))
            return Behaviors.same()

        return Behaviors.receive_message(on_listing)

    return Behaviors.setup(build)


async def main() -> list[str]:
    """Run the example.

    Returns:
        One line per listing the shop was told, then the price it was quoted.
    """
    lines: list[str] = []
    seen: asyncio.Queue[int] = asyncio.Queue()

    async with ActorSystem("receptionist") as system:
        system.spawn(shop(seen), name="shop")
        lines.append(f"shop: {await seen.get()} pricing providers")

        cheap = system.spawn(pricing(cents=90), name="cheap")
        lines.append(f"shop: {await seen.get()} pricing providers")
        system.spawn(pricing(cents=120), name="dear")
        lines.append(f"shop: {await seen.get()} pricing providers")

        # The provider stops for its own reasons. Nobody tells the shop.
        cheap.tell(Close())
        lines.append(f"shop: {await seen.get()} pricing providers")

        # Find, then use what was found. The ref is typed by the key.
        listing = await system.receptionist.ask(
            lambda reply_to: Receptionist.find(PRICING, reply_to), expect=Listing
        )
        (provider,) = listing.instances(PRICING)
        price = await provider.ask(
            lambda reply_to: Quote(sku="X-1", reply_to=reply_to), expect=Price
        )
        lines.append(f"{provider.path.name} quotes {price.cents} cents")

    for line in lines:
        print(line)
    return lines


if __name__ == "__main__":
    asyncio.run(main())
