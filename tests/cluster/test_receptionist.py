"""The receptionist across a cluster: providers on every member, kept current."""

import asyncio
from datetime import timedelta
from typing import Any

from tapio import (
    ActorRef,
    Behavior,
    Behaviors,
    Listing,
    Message,
    Receptionist,
    Registered,
    ServiceKey,
)
from tapio.actor import ActorSystem
from tapio.cluster import Cluster, MemberStatus
from tapio.cluster.receptionist import BRIDGE_NAME, _Tick
from tapio.testkit import (
    IsolatedRemoteSettings,
    IsolatedTapioSettings,
    TestProbe,
    assert_no_leaked_tasks,
)
from tests.cluster.conftest import QUICK, WATCHFUL, Node, cluster_of, seeds_of
from tests.failures import eventually

SYNCING = QUICK.model_copy(
    update={"receptionist_sync_interval": timedelta(milliseconds=100)}
)


class Quote(Message):
    """What a pricing provider accepts. A negative amount stops it."""

    amount: int = 0


PRICING = ServiceKey("pricing", Quote)


def provider() -> Behavior[Quote]:
    """A provider that stops when it is sent a negative quote."""

    async def on_message(message: Quote) -> Behavior[Quote]:
        if message.amount < 0:
            return Behaviors.stopped()
        return Behaviors.same()

    return Behaviors.receive_message(on_message, msg_type=Quote)


async def joined(nodes: tuple[Node, ...]) -> None:
    """Join every node and wait for a converged view."""
    seeds = seeds_of(nodes)
    await asyncio.gather(*(n.cluster.join_seed_nodes(seeds) for n in nodes))
    await eventually(lambda: all(n.cluster.state.converged for n in nodes), within=5.0)


async def register(system: ActorSystem, ref: ActorRef[Quote]) -> None:
    """Register a provider and wait until its own node has listed it."""
    await system.receptionist.ask(
        lambda reply_to: Receptionist.register(PRICING, ref, reply_to),
        expect=Registered,
    )


def subscribed(system: ActorSystem) -> TestProbe[Listing]:
    """A probe subscribed to the pricing listing on one node."""
    probe: TestProbe[Listing] = TestProbe(system, Listing)
    system.receptionist.tell(Receptionist.subscribe(PRICING, probe.ref))
    return probe


async def until_listed(probe: TestProbe[Listing], expected: set[ActorRef[Any]]) -> None:
    """Take listings until one holds exactly the expected providers."""
    async with asyncio.timeout(10):
        while (await probe.expect_message_of(Listing)).instances(PRICING) != expected:
            pass


async def test_a_provider_on_one_member_is_listed_on_every_member():
    with assert_no_leaked_tasks():
        async with cluster_of(3) as nodes:
            await joined(nodes)
            probes = [subscribed(node.system) for node in nodes]
            quotes = nodes[0].system.spawn(provider(), "quotes")

            await register(nodes[0].system, quotes)

            for probe in probes:
                await until_listed(probe, {quotes})


async def test_providers_on_several_members_are_listed_together():
    with assert_no_leaked_tasks():
        async with cluster_of(2) as nodes:
            await joined(nodes)
            spawned = [
                (node, node.system.spawn(provider(), "quotes")) for node in nodes
            ]
            for node, ref in spawned:
                await register(node.system, ref)
            providers: set[ActorRef[Any]] = {ref for _, ref in spawned}

            for node in nodes:
                await until_listed(subscribed(node.system), providers)


async def test_a_provider_that_stops_is_dropped_on_every_member():
    with assert_no_leaked_tasks():
        async with cluster_of(2) as nodes:
            await joined(nodes)
            quotes = nodes[0].system.spawn(provider(), "quotes")
            await register(nodes[0].system, quotes)
            remote = subscribed(nodes[1].system)
            await until_listed(remote, {quotes})

            quotes.tell(Quote(amount=-1))

            await until_listed(remote, set())


async def test_a_member_that_leaves_has_its_providers_dropped():
    with assert_no_leaked_tasks():
        async with cluster_of(2) as nodes:
            await joined(nodes)
            stay, leave = nodes
            quotes = leave.system.spawn(provider(), "quotes")
            await register(leave.system, quotes)
            probe = subscribed(stay.system)
            await until_listed(probe, {quotes})

            await leave.cluster.leave()
            await eventually(
                lambda: stay.status_of(leave.address) is MemberStatus.REMOVED,
                within=10.0,
            )

            # The provider is still running on the node that left. Only the
            # removal takes it out of the listing.
            await until_listed(probe, set())


async def test_an_unreachable_member_is_dropped_and_comes_back_when_it_answers():
    with assert_no_leaked_tasks():
        async with cluster_of(3, settings=WATCHFUL) as nodes:
            await joined(nodes)
            first, _second, odd = nodes
            quotes = odd.system.spawn(provider(), "quotes")
            await register(odd.system, quotes)
            probe = subscribed(first.system)
            await until_listed(probe, {quotes})

            odd.faults.partition()
            await until_listed(probe, set())
            odd.faults.heal()

            await until_listed(probe, {quotes})


async def test_a_change_lost_with_the_link_is_repaired_by_the_next_sync():
    with assert_no_leaked_tasks():
        async with cluster_of(2, settings=SYNCING) as nodes:
            await joined(nodes)
            here, there = nodes
            probe = subscribed(there.system)
            await until_listed(probe, set())
            quotes = here.system.spawn(provider(), "quotes")

            # Short enough that nobody is called unreachable, so nothing but
            # the periodic sync is left to carry the registration across.
            here.faults.partition()
            await register(here.system, quotes)
            await asyncio.sleep(0.05)
            here.faults.heal()

            await until_listed(probe, {quotes})


async def test_the_bridge_does_not_follow_the_default_mailbox_capacity():
    # The daemon does not repeat a membership event that found a full mailbox,
    # so a bounded bridge could go on listing a member that had left.
    settings = IsolatedTapioSettings(
        remote=IsolatedRemoteSettings(bind_port=0), default_mailbox_capacity=1
    )
    with assert_no_leaked_tasks():
        async with ActorSystem("small", settings) as system:
            Cluster(system, SYNCING)
            bridge = system._system._children[BRIDGE_NAME].ref

            # With no await between them, so they all wait in the mailbox.
            for _ in range(5):
                bridge.tell(_Tick())
