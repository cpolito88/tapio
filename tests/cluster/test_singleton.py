"""A cluster singleton: one instance, on the oldest member, moved when it goes.

The probe is the whole point of these tests. It records every start and stop of
the instance across every node in the process, so a second instance running
beside the first, the failure a singleton exists to prevent, shows up as a
concurrency the probe would have seen. These would fail if the instance ran on
more than the oldest member, if it did not reappear when its host was removed,
or if the successor started beside a host that was still running it.
"""

import asyncio
import logging

import pytest

from tapio import (
    Behavior,
    Behaviors,
    Listing,
    Message,
    Receptionist,
    ServiceKey,
    SupervisorStrategy,
    register_message,
)
from tapio.actor import ActorContext, ActorRef, Signal
from tapio.actor.signals import PostStop
from tapio.cluster import ClusterSingleton, KeepMajority
from tapio.testkit import (
    IsolatedManagementSettings,
    TestProbe,
    assert_no_leaked_tasks,
)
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


class Fail(Message):
    """Makes the actor that receives it raise."""


async def test_a_manager_whose_parent_restarts_runs_the_instance_again():
    probe = Probe()
    with assert_no_leaked_tasks():
        async with cluster_of(1) as nodes:
            await joined(nodes)
            (node,) = nodes
            # Built outside the parent, so both of its lives spawn one value.
            manager = ClusterSingleton(instance(probe, node.address), name="one")

            def build(ctx: ActorContext[Fail]) -> Behavior[Fail]:
                ctx.spawn(manager, "singleton")

                async def on_message(message: Fail) -> Behavior[Fail]:
                    raise RuntimeError("restart me")

                return Behaviors.receive_message(on_message, msg_type=Fail)

            parent = node.system.spawn(
                Behaviors.supervise(Behaviors.setup(build)).on_failure(
                    SupervisorStrategy.restart()
                ),
                name="parent",
            )
            await eventually(lambda: probe.running == {node.address}, within=5.0)

            parent.tell(Fail())

            await eventually(lambda: len(probe.starts) == 2, within=5.0)
            assert probe.running == {node.address}
            assert probe.max_seen == 1


async def test_one_manager_value_spawned_on_two_nodes_runs_as_two_managers():
    starts: list[str] = []

    def build(ctx: ActorContext[Ping]) -> Behavior[Ping]:
        starts.append(str(ctx.self_ref.address))

        async def on_message(message: Ping) -> Behavior[Ping]:
            return Behaviors.same()

        return Behaviors.receive_message(on_message, msg_type=Ping)

    with assert_no_leaked_tasks():
        async with cluster_of(2) as nodes:
            await joined(nodes)
            host, successor = sorted(nodes, key=lambda n: n.member.up_number)
            manager = ClusterSingleton(Behaviors.setup(build), name="one")
            for node in nodes:
                node.system.spawn(manager, name="singleton")
            await eventually(lambda: starts == [host.address], within=5.0)

            await host.cluster.leave()

            await eventually(
                lambda: starts == [host.address, successor.address], within=5.0
            )


@register_message()
class Task(Message):
    """Work for the singleton, sent from any node."""

    n: int


TASKS = ServiceKey("singleton-tasks", Task)


async def test_an_instance_that_registers_itself_is_reached_from_every_node():
    # What the docs recommend in place of a proxy.
    got: list[tuple[str, int]] = []

    def build(ctx: ActorContext[Task]) -> Behavior[Task]:
        here = str(ctx.self_ref.address)
        ctx.receptionist.tell(Receptionist.register(TASKS, ctx.self_ref))

        async def on_message(message: Task) -> Behavior[Task]:
            got.append((here, message.n))
            return Behaviors.same()

        return Behaviors.receive_message(on_message, msg_type=Task)

    with assert_no_leaked_tasks():
        async with cluster_of(3) as nodes:
            await joined(nodes)
            host, successor, caller = sorted(nodes, key=lambda n: n.member.up_number)
            for node in nodes:
                node.system.spawn(
                    ClusterSingleton(Behaviors.setup(build), name="one"),
                    name="singleton",
                )
            listings: TestProbe[Listing] = TestProbe(caller.system, Listing)
            caller.system.receptionist.tell(Receptionist.subscribe(TASKS, listings.ref))

            async def send_to_the_instance_on(node: Node) -> None:
                """Wait until the listing names a node's instance, and use it."""
                async with asyncio.timeout(10):
                    while True:
                        listing = await listings.expect_message_of(Listing)
                        refs = listing.instances(TASKS)
                        if [str(ref.address) for ref in refs] == [node.address]:
                            break
                for ref in refs:
                    for n in range(3):
                        ref.tell(Task(n=n))

            await send_to_the_instance_on(host)
            await eventually(lambda: len(got) == 3, within=5.0)
            assert got == [(host.address, n) for n in range(3)]

            await host.cluster.leave()
            await send_to_the_instance_on(successor)
            await eventually(lambda: len(got) == 6, within=5.0)
            assert got[3:] == [(successor.address, n) for n in range(3)]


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


class End(Message):
    """End the instance, one way or the other."""

    fail: bool


def ending(refs: list[ActorRef[End]]) -> Behavior[End]:
    """An instance that ends when it is told to."""

    def build(ctx: ActorContext[End]) -> Behavior[End]:
        refs.append(ctx.self_ref)

        async def on_message(message: End) -> Behavior[End]:
            if message.fail:
                raise RuntimeError("end me")
            return Behaviors.stopped()

        return Behaviors.receive_message(on_message, msg_type=End)

    return Behaviors.setup(build)


@pytest.mark.parametrize("fail", [True, False], ids=["fails", "stops"])
async def test_an_instance_that_ends_by_itself_is_logged_and_not_replaced(
    fail: bool, caplog: pytest.LogCaptureFixture
):
    refs: list[ActorRef[End]] = []
    with assert_no_leaked_tasks():
        async with cluster_of(1) as nodes:
            await joined(nodes)
            nodes[0].system.spawn(ClusterSingleton(ending(refs), name="c"), "singleton")
            await eventually(lambda: len(refs) == 1)

            with caplog.at_level(logging.WARNING, logger="tapio"):
                refs[0].tell(End(fail=fail))
                await eventually(lambda: "ended by itself" in caplog.text)

            assert len(refs) == 1


async def test_an_instance_ended_by_a_handoff_or_a_shutdown_is_not_warned_about(
    caplog: pytest.LogCaptureFixture,
):
    probe = Probe()
    with (
        caplog.at_level(logging.WARNING, logger="tapio"),
        assert_no_leaked_tasks(),
    ):
        async with cluster_of(2) as nodes:
            await joined(nodes)
            for node in nodes:
                managed(probe, node)
            await eventually(lambda: len(probe.running) == 1)
            host = next(node for node in nodes if node.address in probe.running)

            await host.cluster.leave()
            await eventually(lambda: len(probe.starts) == 2, within=5.0)
            await eventually(lambda: host.address not in probe.running)
        # The second instance ended with its system.
        assert probe.running == set()

    assert "ended by itself" not in caplog.text
