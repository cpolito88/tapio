"""The receptionist: registering, finding and subscribing by service key."""

import asyncio
import logging
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from typing import Any, cast

import pytest

from tapio import (
    ActorRef,
    ActorSystem,
    Behavior,
    Behaviors,
    DeadLetter,
    Deregistered,
    Listing,
    Message,
    MessageTypeError,
    Receptionist,
    Registered,
    ServiceKey,
    SupervisorStrategy,
)
from tapio.actor import ActorContext
from tapio.actor.adapter import AdapterRef
from tapio.actor.mailbox import MailboxConfig
from tapio.actor.receptionist import (
    PeerJoined,
    PeerLeft,
    ReceptionistEntries,
    _Receptionist,
)
from tapio.testkit import (
    IsolatedRemoteSettings,
    IsolatedTapioSettings,
    TestProbe,
    assert_no_leaked_tasks,
)
from tests.failures import eventually
from tests.internals import cell_of


class Quote(Message):
    """What a pricing provider accepts. A negative amount stops it."""

    amount: int = 0


class Refund(Message):
    """What a provider of another service accepts."""


PRICING = ServiceKey("pricing", Quote)


def provider() -> Behavior[Quote]:
    """A provider that stops when it is sent a negative quote."""

    async def on_message(message: Quote) -> Behavior[Quote]:
        if message.amount < 0:
            return Behaviors.stopped()
        return Behaviors.same()

    return Behaviors.receive_message(on_message, msg_type=Quote)


def refunds() -> Behavior[Refund]:
    """A provider of refunds, which does nothing."""

    async def on_message(message: Refund) -> Behavior[Refund]:
        return Behaviors.same()

    return Behaviors.receive_message(on_message, msg_type=Refund)


async def register(
    system: ActorSystem, key: ServiceKey[Any], ref: ActorRef[Any]
) -> None:
    """Register a provider and wait until the receptionist has listed it."""
    await system.receptionist.ask(
        lambda reply_to: Receptionist.register(key, ref, reply_to), expect=Registered
    )


async def find(system: ActorSystem, key: ServiceKey[Any]) -> frozenset[ActorRef[Any]]:
    """Ask for the providers of a key."""
    listing = await system.receptionist.ask(
        lambda reply_to: Receptionist.find(key, reply_to), expect=Listing
    )
    return listing.instances(key)


def test_a_key_is_its_name_and_its_message_type():
    assert ServiceKey("pricing", Quote) == PRICING
    assert hash(ServiceKey("pricing", Quote)) == hash(PRICING)
    assert ServiceKey("pricing", Refund) != PRICING
    assert ServiceKey("quotes", Quote) != PRICING
    assert PRICING.name == "pricing"
    assert PRICING.msg_type is Quote


def test_a_union_keys_type_name_does_not_depend_on_its_order():
    either: ServiceKey[Quote | Refund] = ServiceKey("either", Quote | Refund)
    other: ServiceKey[Quote | Refund] = ServiceKey("either", Refund | Quote)

    assert either == other
    assert either.type_name == other.type_name
    assert either.type_name == " | ".join(
        sorted([f"{__name__}.Quote", f"{__name__}.Refund"])
    )


def test_a_key_refuses_an_empty_name_and_a_type_that_is_not_a_message():
    with pytest.raises(ValueError, match="needs a name"):
        ServiceKey("", Quote)
    with pytest.raises(MessageTypeError):
        ServiceKey("ints", cast(type[Message], int))


async def test_a_registered_provider_is_found(system: ActorSystem):
    quotes = system.spawn(provider(), "quotes")

    await register(system, PRICING, quotes)

    assert await find(system, PRICING) == {quotes}


async def test_a_key_with_no_providers_is_found_empty(system: ActorSystem):
    assert await find(system, PRICING) == frozenset()


async def test_every_provider_of_a_key_is_listed(system: ActorSystem):
    first = system.spawn(provider(), "first")
    second = system.spawn(provider(), "second")

    await register(system, PRICING, first)
    await register(system, PRICING, second)

    assert await find(system, PRICING) == {first, second}


async def test_keys_that_share_a_name_list_different_providers(system: ActorSystem):
    quotes = system.spawn(provider(), "quotes")
    refund = system.spawn(refunds(), "refunds")
    refund_pricing = ServiceKey("pricing", Refund)

    await register(system, PRICING, quotes)
    await register(system, refund_pricing, refund)

    assert await find(system, PRICING) == {quotes}
    assert await find(system, refund_pricing) == {refund}


async def test_a_subscriber_hears_the_current_listing_then_each_change(
    system: ActorSystem,
):
    probe: TestProbe[Listing] = TestProbe(system, Listing)
    quotes = system.spawn(provider(), "quotes")

    system.receptionist.tell(Receptionist.subscribe(PRICING, probe.ref))
    first = await probe.expect_message_of(Listing)
    await register(system, PRICING, quotes)
    second = await probe.expect_message_of(Listing)

    assert first.instances(PRICING) == frozenset()
    assert second.instances(PRICING) == {quotes}


async def test_subscribing_again_sends_the_current_listing_again(
    system: ActorSystem,
):
    quotes = system.spawn(provider(), "quotes")
    await register(system, PRICING, quotes)
    probe: TestProbe[Listing] = TestProbe(system, Listing)

    for _ in range(2):
        system.receptionist.tell(Receptionist.subscribe(PRICING, probe.ref))
        listing = await probe.expect_message_of(Listing)
        assert listing.instances(PRICING) == {quotes}

    # It is still one subscriber, so a change is told once.
    await register(system, PRICING, system.spawn(provider(), "more"))
    await probe.expect_message_of(Listing)
    await probe.expect_no_message()


class _Fail(Message):
    """Make the subscriber raise."""


async def test_a_subscriber_that_restarts_hears_the_current_listing(
    system: ActorSystem,
):
    await register(system, PRICING, system.spawn(provider(), "quotes"))
    lives: list[list[int]] = []

    def build(ctx: ActorContext[Listing | _Fail]) -> Behavior[Listing | _Fail]:
        heard: list[int] = []
        lives.append(heard)
        ctx.receptionist.tell(Receptionist.subscribe(PRICING, ctx.self_ref))

        async def on_message(message: Listing | _Fail) -> Behavior[Listing | _Fail]:
            if isinstance(message, _Fail):
                raise RuntimeError("restart me")
            heard.append(len(message.services))
            return Behaviors.same()

        return Behaviors.receive_message(on_message, msg_type=Listing | _Fail)

    shop = system.spawn(
        Behaviors.supervise(Behaviors.setup(build)).on_failure(
            SupervisorStrategy.restart()
        ),
        "shop",
    )
    await eventually(lambda: lives == [[1]])

    shop.tell(_Fail())

    await eventually(lambda: lives == [[1], [1]])


async def test_registering_a_provider_twice_lists_it_once(system: ActorSystem):
    probe: TestProbe[Listing] = TestProbe(system, Listing)
    quotes = system.spawn(provider(), "quotes")
    system.receptionist.tell(Receptionist.subscribe(PRICING, probe.ref))
    await probe.expect_message_of(Listing)

    await register(system, PRICING, quotes)
    await probe.expect_message_of(Listing)
    await register(system, PRICING, quotes)

    await probe.expect_no_message()
    assert await find(system, PRICING) == {quotes}


async def test_a_provider_that_stops_is_removed(system: ActorSystem):
    probe: TestProbe[Listing] = TestProbe(system, Listing)
    quotes = system.spawn(provider(), "quotes")
    await register(system, PRICING, quotes)
    system.receptionist.tell(Receptionist.subscribe(PRICING, probe.ref))
    await probe.expect_message_of(Listing)

    quotes.tell(Quote(amount=-1))

    removed = await probe.expect_message_of(Listing)
    assert removed.instances(PRICING) == frozenset()
    assert await find(system, PRICING) == frozenset()


async def test_a_deregistered_provider_is_removed_and_no_longer_watched(
    system: ActorSystem,
):
    quotes = system.spawn(provider(), "quotes")
    await register(system, PRICING, quotes)
    assert cell_of(quotes).watchers != ()

    reply = await system.receptionist.ask(
        lambda reply_to: Receptionist.deregister(PRICING, quotes, reply_to),
        expect=Deregistered,
    )

    assert reply == Deregistered(key=PRICING, service=quotes)
    assert await find(system, PRICING) == frozenset()
    assert cell_of(quotes).watchers == ()


async def test_a_provider_of_two_keys_stays_watched_until_both_let_it_go(
    system: ActorSystem,
):
    quotes = system.spawn(provider(), "quotes")
    other = ServiceKey("quotes", Quote)
    await register(system, PRICING, quotes)
    await register(system, other, quotes)

    await system.receptionist.ask(
        lambda reply_to: Receptionist.deregister(PRICING, quotes, reply_to),
        expect=Deregistered,
    )

    assert cell_of(quotes).watchers != ()
    assert await find(system, other) == {quotes}


async def test_a_provider_that_is_also_a_subscriber_stays_watched(
    system: ActorSystem,
):
    both = system.spawn(_listener([]), "both")
    listeners = ServiceKey("listeners", Listing)
    system.receptionist.tell(Receptionist.subscribe(PRICING, both))
    await register(system, listeners, both)

    await system.receptionist.ask(
        lambda reply_to: Receptionist.deregister(listeners, both, reply_to),
        expect=Deregistered,
    )

    assert cell_of(both).watchers != ()


async def test_an_actor_stays_watched_while_one_of_its_adapters_is_registered(
    system: ActorSystem,
):
    made: list[AdapterRef[Any]] = []

    def build(ctx: ActorContext[Quote]) -> Behavior[Quote]:
        made.append(_adapter(ctx, lambda listing: Quote(), Listing))
        made.append(_adapter(ctx, lambda refund: Quote(), Refund))
        return provider()

    owner = system.spawn(Behaviors.setup(build), "owner")
    await eventually(lambda: len(made) == 2)
    listings, refunds = made
    await register(system, ServiceKey("listings", Listing), listings)
    await register(system, ServiceKey("refunds", Refund), refunds)

    listings.release()

    assert await find(system, ServiceKey("refunds", Refund)) == {refunds}
    assert cell_of(owner).watchers != ()


async def test_a_subscriber_that_stops_is_forgotten(system: ActorSystem):
    letters: list[DeadLetter] = []
    system.dead_letters.subscribe(letters.append)
    subscriber = system.spawn(_listener([]), "subscriber")
    system.receptionist.tell(Receptionist.subscribe(PRICING, subscriber))
    await eventually(lambda: cell_of(subscriber).watchers != ())

    subscriber.tell(_Stop())
    await eventually(lambda: system.refs.lookup(subscriber.path) is None)
    await register(system, PRICING, system.spawn(provider(), "quotes"))

    assert [letter for letter in letters if isinstance(letter.message, Listing)] == []


async def test_an_unsubscribed_actor_hears_no_more(system: ActorSystem):
    probe: TestProbe[Listing] = TestProbe(system, Listing)
    system.receptionist.tell(Receptionist.subscribe(PRICING, probe.ref))
    await probe.expect_message_of(Listing)

    system.receptionist.tell(Receptionist.unsubscribe(PRICING, probe.ref))
    await register(system, PRICING, system.spawn(provider(), "quotes"))

    await probe.expect_no_message()


async def test_a_message_adapter_can_subscribe(system: ActorSystem):
    heard: list[int] = []
    owner = system.spawn(_listener(heard), "owner")
    owner.tell(_Subscribe())
    await eventually(lambda: heard == [0])

    await register(system, PRICING, system.spawn(provider(), "quotes"))

    await eventually(lambda: heard == [0, 1])


async def test_a_listing_that_found_a_full_mailbox_is_sent_again(
    system: ActorSystem, caplog: pytest.LogCaptureFixture
):
    heard: list[int] = []
    gate = asyncio.Event()

    async def on_listing(listing: Listing) -> Behavior[Listing]:
        heard.append(len(listing.services))
        await gate.wait()
        return Behaviors.same()

    busy = system.spawn(
        Behaviors.receive_message(on_listing, msg_type=Listing),
        "busy",
        MailboxConfig(capacity=1),
    )
    system.receptionist.tell(Receptionist.subscribe(PRICING, busy))
    await eventually(lambda: heard == [0])

    with caplog.at_level(logging.WARNING, logger="tapio"):
        # The first listing fills the mailbox and the other two are refused.
        for n in range(3):
            await register(system, PRICING, system.spawn(provider(), f"quotes-{n}"))
        # Long enough for it to be refused again, more than once.
        await asyncio.sleep(0.5)
        gate.set()
        await eventually(lambda: heard[-1] == 3)

    await asyncio.sleep(0.3)
    assert heard == [0, 1, 3]
    assert caplog.text.count("missed a Listing") == 1


@pytest.mark.parametrize("ending", ["unsubscribe", "stop"])
async def test_a_subscriber_that_missed_a_listing_and_left_is_not_tried_again(
    system: ActorSystem, monkeypatch: pytest.MonkeyPatch, ending: str
):
    retries: list[set[ActorRef[Any]]] = []
    send_missed = _Receptionist._send_missed

    def counted(self: _Receptionist) -> None:
        retries.append(set().union(*self._missed.values()))
        send_missed(self)

    monkeypatch.setattr(_Receptionist, "_send_missed", counted)
    heard: list[int] = []
    gate = asyncio.Event()

    async def on_listing(listing: Listing) -> Behavior[Listing]:
        heard.append(len(listing.services))
        await gate.wait()
        return Behaviors.stopped()

    busy = system.spawn(
        Behaviors.receive_message(on_listing, msg_type=Listing),
        "busy",
        MailboxConfig(capacity=1),
    )
    system.receptionist.tell(Receptionist.subscribe(PRICING, busy))
    await eventually(lambda: heard == [0])
    for n in range(2):
        await register(system, PRICING, system.spawn(provider(), f"quotes-{n}"))
    await eventually(lambda: len(retries) > 1 and retries[-1] == {busy})

    if ending == "unsubscribe":
        system.receptionist.tell(Receptionist.unsubscribe(PRICING, busy))
    else:
        gate.set()
        await eventually(lambda: system.refs.lookup(busy.path) is None)
    await find(system, PRICING)
    retries.clear()
    await asyncio.sleep(0.5)

    # A retry may already have been on its way, with nobody left to try.
    assert retries in ([], [set()])
    gate.set()


async def test_a_released_adapter_is_no_longer_a_provider_or_a_subscriber(
    system: ActorSystem,
):
    heard: list[int] = []
    made: list[AdapterRef[Any]] = []

    def build(ctx: ActorContext[Quote]) -> Behavior[Quote]:
        def hear(listing: Listing) -> Quote:
            heard.append(len(listing.services))
            return Quote()

        made.append(_adapter(ctx, hear, Listing))
        made.append(_adapter(ctx, lambda refund: Quote(), Refund))
        return provider()

    owner = system.spawn(Behaviors.setup(build), "owner")
    await eventually(lambda: len(made) == 2)
    listings, refunded = made
    key = ServiceKey("refunds", Refund)
    system.receptionist.tell(Receptionist.subscribe(PRICING, listings))
    await register(system, key, refunded)
    await eventually(lambda: heard == [0])

    listings.release()
    refunded.release()

    assert await find(system, key) == frozenset()
    await register(system, PRICING, system.spawn(provider(), "quotes"))
    assert heard == [0]
    # Nothing it holds needs the owner watched any more.
    assert cell_of(owner).watchers == ()


async def test_an_adapter_released_from_another_thread_is_removed(
    system: ActorSystem,
):
    made: list[AdapterRef[Any]] = []

    def build(ctx: ActorContext[Quote]) -> Behavior[Quote]:
        made.append(_adapter(ctx, lambda refund: Quote(), Refund))
        return provider()

    system.spawn(Behaviors.setup(build), "owner")
    await eventually(lambda: len(made) == 1)
    key = ServiceKey("refunds", Refund)
    await register(system, key, made[0])

    await asyncio.to_thread(made[0].release)

    await _eventually_found(system, set(), key)


async def test_an_adapter_that_was_already_released_is_refused(
    system: ActorSystem, caplog: pytest.LogCaptureFixture
):
    made: list[AdapterRef[Any]] = []

    def build(ctx: ActorContext[Quote]) -> Behavior[Quote]:
        made.append(_adapter(ctx, lambda refund: Quote(), Refund))
        return provider()

    system.spawn(Behaviors.setup(build), "owner")
    await eventually(lambda: len(made) == 1)
    made[0].release()
    key = ServiceKey("refunds", Refund)

    with caplog.at_level(logging.WARNING, logger="tapio"):
        system.receptionist.tell(Receptionist.register(key, made[0]))
        assert await find(system, key) == frozenset()

    assert "the adapter was released" in caplog.text


async def test_an_actor_registers_itself_through_its_context(system: ActorSystem):
    def self_registering() -> Behavior[Quote]:
        def build(ctx: ActorContext[Quote]) -> Behavior[Quote]:
            ctx.receptionist.tell(Receptionist.register(PRICING, ctx.self_ref))
            return provider()

        return Behaviors.setup(build)

    quotes = system.spawn(self_registering(), "quotes")

    await eventually(lambda: cell_of(quotes).watchers != ())
    assert await find(system, PRICING) == {quotes}


async def test_a_ref_that_cannot_be_watched_is_refused(
    system: ActorSystem, caplog: pytest.LogCaptureFixture
):
    probe: TestProbe[Registered] = TestProbe(system, Registered)
    gone = system.spawn(provider(), "gone")
    gone.tell(Quote(amount=-1))
    await eventually(lambda: system.refs.lookup(gone.path) is None)
    dead = system.resolve_path(system.address, gone.path)

    with caplog.at_level(logging.WARNING, logger="tapio"):
        system.receptionist.tell(Receptionist.register(PRICING, dead, probe.ref))
        await probe.expect_no_message()

    assert "refused" in caplog.text
    assert await find(system, PRICING) == frozenset()


async def test_a_subscriber_that_refuses_listings_does_not_stop_the_others(
    system: ActorSystem, caplog: pytest.LogCaptureFixture
):
    probe: TestProbe[Listing] = TestProbe(system, Listing)
    wrong = system.spawn(provider(), "wrong")

    with caplog.at_level(logging.WARNING, logger="tapio"):
        system.receptionist.tell(
            Receptionist.subscribe(PRICING, cast(ActorRef[Listing], wrong))
        )
        system.receptionist.tell(Receptionist.subscribe(PRICING, probe.ref))
        await probe.expect_message_of(Listing)

    assert "could not send Listing" in caplog.text


def test_a_listing_gives_its_refs_only_for_its_own_key():
    listing = Listing(key=PRICING, services=frozenset())

    assert listing.is_for(PRICING)
    assert not listing.is_for(ServiceKey("other", Quote))
    with pytest.raises(ValueError, match="this listing is for"):
        listing.instances(ServiceKey("other", Quote))


async def test_a_peer_s_providers_are_listed_until_it_leaves():
    with assert_no_leaked_tasks():
        async with _remoting("one") as one, _remoting("two") as two:
            quotes = two.spawn(provider(), "quotes")
            probe: TestProbe[Listing] = TestProbe(one, Listing)
            one.receptionist.tell(Receptionist.subscribe(PRICING, probe.ref))
            await probe.expect_message_of(Listing)

            _raw(one).tell(PeerJoined(address=str(two.address), uid=two.uid))
            _raw(one).tell(_entries(two, version=1, refs=(quotes,)))
            listed = await probe.expect_message_of(Listing)
            _raw(one).tell(PeerLeft(address=str(two.address), uid=two.uid))
            dropped = await probe.expect_message_of(Listing)

            assert listed.instances(PRICING) == {quotes}
            assert dropped.instances(PRICING) == frozenset()


async def test_entries_from_a_stranger_or_a_stale_version_are_ignored():
    with assert_no_leaked_tasks():
        async with _remoting("one") as one, _remoting("two") as two:
            first = two.spawn(provider(), "first")
            second = two.spawn(provider(), "second")
            _raw(one).tell(_entries(two, version=1, refs=(first,)))
            assert await find(one, PRICING) == frozenset()

            _raw(one).tell(PeerJoined(address=str(two.address), uid=two.uid))
            _raw(one).tell(_entries(two, version=2, refs=(first,)))
            _raw(one).tell(_entries(two, version=1, refs=(second,)))
            _raw(one).tell(_entries(two, version=2, uid=two.uid + 1))

            assert await find(one, PRICING) == {first}


async def test_a_peer_that_restarts_loses_what_its_previous_incarnation_held():
    with assert_no_leaked_tasks():
        async with _remoting("one") as one, _remoting("two") as two:
            quotes = two.spawn(provider(), "quotes")
            address = str(two.address)
            _raw(one).tell(PeerJoined(address=address, uid=two.uid))
            _raw(one).tell(_entries(two, version=5, refs=(quotes,)))
            assert await find(one, PRICING) == {quotes}

            _raw(one).tell(PeerJoined(address=address, uid=two.uid + 1))

            assert await find(one, PRICING) == frozenset()


async def test_a_late_leave_of_an_old_incarnation_keeps_the_new_one():
    with assert_no_leaked_tasks():
        async with _remoting("one") as one, _remoting("two") as two:
            quotes = two.spawn(provider(), "quotes")
            address = str(two.address)
            _raw(one).tell(PeerJoined(address=address, uid=two.uid))
            _raw(one).tell(_entries(two, version=1, refs=(quotes,)))

            _raw(one).tell(PeerLeft(address=address, uid=two.uid - 1))

            assert await find(one, PRICING) == {quotes}


async def test_two_receptionists_that_know_each_other_sync_both_ways():
    with assert_no_leaked_tasks():
        async with _remoting("one") as one, _remoting("two") as two:
            for system in (one, two):
                system.refs.register_well_known(system.receptionist)
            here = one.spawn(provider(), "here")
            there = two.spawn(provider(), "there")
            await register(one, PRICING, here)
            await register(two, PRICING, there)

            _raw(one).tell(PeerJoined(address=str(two.address), uid=two.uid))
            _raw(two).tell(PeerJoined(address=str(one.address), uid=one.uid))

            await _eventually_found(one, {here, there})
            await _eventually_found(two, {here, there})


@pytest.mark.parametrize("wait", [False, True], ids=["burst", "one-by-one"])
async def test_many_registrations_are_sent_to_a_peer_together(
    monkeypatch: pytest.MonkeyPatch, wait: bool
):
    # Each send holds every registration, so one per change costs the square of
    # the burst and holds up the heartbeats on the same link.
    versions: list[int] = []
    send = _Receptionist._send

    def counted(self: _Receptionist, *args: Any, **kwargs: Any) -> None:
        versions.append(self._version)
        send(self, *args, **kwargs)

    with assert_no_leaked_tasks():
        async with _remoting("one") as one, _remoting("two") as two:
            for system in (one, two):
                system.refs.register_well_known(system.receptionist)
            _raw(one).tell(PeerJoined(address=str(two.address), uid=two.uid))
            _raw(two).tell(PeerJoined(address=str(one.address), uid=one.uid))
            providers = {one.spawn(provider(), f"quotes-{n}") for n in range(100)}
            first = one.spawn(provider(), "first")
            await register(one, PRICING, first)
            await _eventually_found(two, {first})
            monkeypatch.setattr(_Receptionist, "_send", counted)

            for ref in providers:
                if wait:
                    await register(one, PRICING, ref)
                else:
                    one.receptionist.tell(Receptionist.register(PRICING, ref))

            await _eventually_found(two, {first, *providers})
            assert len(versions) < 20


async def test_the_receptionist_does_not_follow_the_default_mailbox_capacity():
    settings = IsolatedTapioSettings(default_mailbox_capacity=1)
    with assert_no_leaked_tasks():
        async with ActorSystem("small", settings) as system:
            providers = [system.spawn(provider(), f"quotes-{n}") for n in range(5)]

            # With no await between them, so they all wait in the mailbox.
            for ref in providers:
                system.receptionist.tell(Receptionist.register(PRICING, ref))

            assert await find(system, PRICING) == set(providers)


def _adapter(
    ctx: ActorContext[Quote], adapt: Callable[[Any], Quote], accepts: type[Message]
) -> AdapterRef[Any]:
    """An adapter, typed as one so that it can be released."""
    adapter: ActorRef[Any] = ctx.message_adapter(adapt, msg_type=accepts)
    assert isinstance(adapter, AdapterRef)
    return adapter


class _Stop(Message):
    """Stop the listener."""


class _Subscribe(Message):
    """Have the listener subscribe through an adapter."""


class _Heard(Message):
    """What the listener's adapter turns a listing into."""

    count: int


def _listener(heard: list[int]) -> Behavior[Any]:
    """An actor that subscribes through an adapter and counts each listing."""

    def build(ctx: ActorContext[Any]) -> Behavior[Any]:
        adapter: ActorRef[Listing] = ctx.message_adapter(
            lambda listing: _Heard(count=len(listing.services)), msg_type=Listing
        )

        async def on_message(message: Any) -> Behavior[Any]:
            match message:
                case _Stop():
                    return Behaviors.stopped()
                case _Subscribe():
                    ctx.receptionist.tell(Receptionist.subscribe(PRICING, adapter))
                case _Heard():
                    heard.append(message.count)
            return Behaviors.same()

        return Behaviors.receive_message(
            on_message, msg_type=_Stop | _Subscribe | _Heard | Listing
        )

    return Behaviors.setup(build)


def _entries(
    peer: ActorSystem,
    *,
    version: int,
    refs: tuple[ActorRef[Any], ...] = (),
    uid: int | None = None,
) -> ReceptionistEntries:
    """What a peer would send, written by hand."""
    return ReceptionistEntries(
        address=str(peer.address),
        uid=peer.uid if uid is None else uid,
        version=version,
        services={PRICING.name: {PRICING.type_name: refs}} if refs else {},
    )


def _raw(system: ActorSystem) -> ActorRef[Any]:
    """The receptionist, typed to take what only the cluster sends it."""
    return system.receptionist


async def _eventually_found(
    system: ActorSystem, expected: set[ActorRef[Any]], key: ServiceKey[Any] = PRICING
) -> None:
    """Subscribe, and wait for a listing that holds what is expected."""
    probe: TestProbe[Listing] = TestProbe(system, Listing)
    system.receptionist.tell(Receptionist.subscribe(key, probe.ref))
    seen = (await probe.expect_message_of(Listing)).instances(key)
    while seen != expected:
        seen = (await probe.expect_message_of(Listing)).instances(key)


@asynccontextmanager
async def _remoting(name: str) -> AsyncIterator[ActorSystem]:
    """A system listening on a loopback port, terminated when the block ends."""
    system = ActorSystem(
        name, IsolatedTapioSettings(remote=IsolatedRemoteSettings(bind_port=0))
    )
    try:
        yield system
    finally:
        await system.terminate()
