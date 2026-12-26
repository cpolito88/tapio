"""A cluster singleton: one instance, on the oldest member, moved when it goes.

The probe is the whole point of these tests. It records every start and stop of
the instance across every node in the process, so a second instance running
beside the first, the failure a singleton exists to prevent, shows up as a
concurrency the probe would have seen. These would fail if the instance ran on
more than the oldest member, if it did not reappear when its host was removed,
or if the successor started beside a host that was still running it.
"""

import asyncio

import pytest

from tapio import Behavior, Behaviors, Message
from tapio.actor import ActorContext, Signal
from tapio.actor.signals import PostStop
from tapio.cluster import ClusterSingleton, KeepMajority
from tapio.testkit import IsolatedManagementSettings, assert_no_leaked_tasks
from tests.cluster.conftest import (
    WATCHFUL,
    Node,
    cluster_of,
    management_port,
    management_request,
    replacement_for,
    seeds_of,
)
from tests.failures import eventually

# Detect a lost node quickly and down it quickly, so the handoff a test is
# about happens in a test's patience rather than a deployment's.
DECISIVE = WATCHFUL.model_copy(update={"down_after": WATCHFUL.heartbeat_interval * 4})


class Ping(Message):
    """A message the instance does not need to do anything with."""


class Probe:
    """What every instance reports its life to, across every node."""

    def __init__(self) -> None:
        """Start with nothing running and nothing seen."""
        self.running: set[str] = set()
        self.starts: list[str] = []
        self.max_seen = 0

    def started(self, address: str) -> None:
        """Record that an instance started on a node."""
        self.starts.append(address)
        self.running.add(address)
        self.max_seen = max(self.max_seen, len(self.running))

    def stopped(self, address: str) -> None:
        """Record that the instance on a node stopped."""
        self.running.discard(address)


def instance(probe: Probe, address: str) -> Behavior[Ping]:
    """The singleton instance: it reports its start and stop to the probe.

    Args:
        probe: Where the instance's life is recorded.
        address: The node it runs on, which is what the probe tracks.

    Returns:
        The behavior.
    """

    def build(ctx: ActorContext[Ping]) -> Behavior[Ping]:
        probe.started(address)

        async def on_message(message: Ping) -> Behavior[Ping]:
            return Behaviors.same()

        async def on_signal(ctx: ActorContext[Ping], signal: Signal) -> Behavior[Ping]:
            if isinstance(signal, PostStop):
                probe.stopped(address)
            return Behaviors.same()

        return Behaviors.receive_message(on_message, msg_type=Ping, on_signal=on_signal)

    return Behaviors.setup(build)


async def joined(nodes, seeds=None):
    """Join every node and wait for a converged view."""
    seeds = seeds if seeds is not None else seeds_of(nodes)
    await asyncio.gather(*(n.cluster.join_seed_nodes(seeds) for n in nodes))
    await eventually(lambda: all(n.cluster.state.converged for n in nodes), within=5.0)


async def test_a_singleton_runs_on_the_oldest_member_alone():
    probe = Probe()
    with assert_no_leaked_tasks():
        async with cluster_of(3) as nodes:
            await joined(nodes)
            for node in nodes:
                node.system.spawn(
                    ClusterSingleton(instance(probe, node.address), name="coordinator"),
                    name="singleton",
                )

            await eventually(lambda: len(probe.running) == 1, within=5.0)
            oldest = min(nodes, key=lambda n: n.member.up_number)
            assert probe.running == {oldest.address}
            # The one that matters: never two at once, even for a moment while
            # the managers were working out which of them was oldest.
            assert probe.max_seen == 1


async def test_a_graceful_leave_does_not_overlap_two_instances():
    probe = Probe()
    with assert_no_leaked_tasks():
        async with cluster_of(3) as nodes:
            await joined(nodes)
            for node in nodes:
                node.system.spawn(
                    ClusterSingleton(instance(probe, node.address), name="coordinator"),
                    name="singleton",
                )
            await eventually(lambda: len(probe.running) == 1, within=5.0)
            host = next(iter(probe.running))
            host_node = next(node for node in nodes if node.address == host)

            # A graceful leave, not a crash. The host walks out through
            # leaving, exiting and removed, and it is the node that drives its
            # own transition, so it hears MemberLeaving first and lets its
            # instance go before a successor computed from the removal starts.
            await host_node.cluster.leave()

            await eventually(
                lambda: len(probe.running) == 1 and host not in probe.running,
                within=15.0,
            )
            # The one that matters: the successor never ran beside the host,
            # even for the gossip round between leaving and removed.
            assert probe.max_seen == 1
            assert any(address != host for address in probe.starts)


async def test_a_singleton_reappears_when_its_host_is_removed():
    probe = Probe()
    with assert_no_leaked_tasks():
        async with cluster_of(3, settings=DECISIVE, downing=KeepMajority()) as nodes:
            await joined(nodes)
            for node in nodes:
                node.system.spawn(
                    ClusterSingleton(instance(probe, node.address), name="coordinator"),
                    name="singleton",
                )
            await eventually(lambda: len(probe.running) == 1, within=5.0)
            host = next(iter(probe.running))

            # The host goes away for real, the way a crashed node does. The
            # majority sees it fall silent, downs it, and writes it off.
            host_node = next(node for node in nodes if node.address == host)
            await host_node.system.terminate()

            # It comes back on a surviving node, and only once the host was
            # removed, so the two never ran together.
            await eventually(
                lambda: len(probe.running) == 1 and host not in probe.running,
                within=15.0,
            )
            assert probe.max_seen == 1
            assert any(address != host for address in probe.starts)


def managed(probe: Probe, node: Node) -> None:
    """Spawn the singleton's manager on one node."""
    node.system.spawn(
        ClusterSingleton(instance(probe, node.address), name="coordinator"),
        name="singleton",
    )


async def test_a_singleton_survives_its_host_restarting_at_the_same_address():
    # The old host must not stay the oldest once another process answers at its
    # address, since no manager would start the instance for it.
    probe = Probe()
    with assert_no_leaked_tasks():
        async with cluster_of(3) as nodes:
            await joined(nodes)
            for node in nodes:
                managed(probe, node)
            host, second, third = nodes
            await eventually(lambda: probe.running == {host.address}, within=5.0)

            await host.system.terminate()
            async with replacement_for(host) as again:
                await again.cluster.join_seed_nodes([second.address, third.address])
                managed(probe, again)

                await eventually(lambda: probe.running == {second.address}, within=10.0)


async def test_a_singleton_moves_when_a_host_that_restarted_once_leaves(
    monkeypatch: pytest.MonkeyPatch,
):
    probe = Probe()
    with assert_no_leaked_tasks():
        async with cluster_of(3) as nodes:
            seed, host, successor = nodes
            await joined((seed, host))
            await host.system.terminate()
            # The removed incarnation outranks the live one when its uid is
            # higher. Uids are random, so the replacement draws a short one.
            monkeypatch.setattr("tapio.actor.system._UID_BITS", 16)
            async with replacement_for(host) as again:
                assert again.system.uid < host.system.uid
                await joined((again,), seeds=[seed.address])
                await joined((successor,), seeds=[seed.address])
                for node in (again, successor):
                    managed(probe, node)
                await seed.cluster.leave()
                await eventually(lambda: probe.running == {again.address}, within=5.0)

                await again.system.terminate()

                await eventually(
                    lambda: probe.running == {successor.address}, within=5.0
                )


async def test_a_late_manager_never_runs_a_second_instance_while_learning_the_oldest():
    # node3 is the oldest and sorts last. A manager spawned after the join was
    # told about members in address order, so node1 heard of itself first and
    # ran the instance until it heard of node3.
    probe = Probe()
    with assert_no_leaked_tasks():
        async with cluster_of(3) as nodes:
            first, second, oldest = nodes
            await joined(nodes, seeds=[oldest.address, first.address, second.address])
            assert min(nodes, key=lambda n: n.member.up_number) is oldest
            for node in nodes:
                managed(probe, node)

            await eventually(lambda: probe.running == {oldest.address}, within=5.0)
            assert probe.max_seen == 1


async def test_a_leave_asked_for_on_another_node_does_not_overlap_two_instances():
    # The next oldest handles the operator's leave first. It used to start the
    # instance in the same turn, a gossip round before the host heard of it.
    probe = Probe()
    with assert_no_leaked_tasks():
        async with cluster_of(
            3, management=IsolatedManagementSettings(bind_port=0)
        ) as nodes:
            await joined(nodes)
            for node in nodes:
                managed(probe, node)
            host, successor, _ = nodes
            await eventually(lambda: probe.running == {host.address}, within=5.0)

            code, _ = await management_request(
                management_port(successor),
                "POST",
                "/leave",
                body={"address": host.address},
            )

            assert code == 202
            await eventually(lambda: probe.running == {successor.address}, within=15.0)
            assert probe.max_seen == 1


async def test_a_downed_host_lets_its_instance_go():
    # A node on the losing side of a split never sees itself removed, so it
    # never heard an event that would make it stop the instance.
    probe = Probe()
    with assert_no_leaked_tasks():
        async with cluster_of(3, settings=DECISIVE, downing=KeepMajority()) as nodes:
            await joined(nodes)
            for node in nodes:
                managed(probe, node)
            host, successor, _ = nodes
            await eventually(lambda: probe.running == {host.address}, within=5.0)

            host.faults.partition()

            await eventually(lambda: probe.running == {successor.address}, within=15.0)
