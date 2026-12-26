"""Five systems, real sockets, and the membership they agree on.

These are the tests that would fail if gossip stopped spreading, if the leader
rule stopped agreeing with itself, or if a graceful leave stopped reaching
every node.
"""

import asyncio
import logging
from collections.abc import Callable
from datetime import timedelta

import pytest
from pydantic import ValidationError

from tapio.actor import ActorPath, ActorSystem
from tapio.cluster import Cluster, MemberStatus
from tapio.cluster.daemon import daemon_uri
from tapio.cluster.member import Member
from tapio.cluster.messages import Join, Leave, Seeds, WireMessage
from tapio.errors import ClusterError, MessageEncodingError
from tapio.remote.registry import key_for_type
from tapio.testkit import assert_no_leaked_tasks
from tests.cluster.conftest import (
    WATCHFUL,
    Node,
    cluster_of,
    replacement_for,
    seeds_of,
)
from tests.failures import eventually


def _removed(node: Node, address: str) -> Callable[[], bool]:
    """Whether this node has seen the member at an address removed."""
    return lambda: node.status_of(address) is MemberStatus.REMOVED


NODES = 5


async def test_a_cluster_converges_from_a_cold_start():
    with assert_no_leaked_tasks():
        async with cluster_of(NODES) as nodes:
            seeds = seeds_of(nodes)

            await asyncio.gather(*(n.cluster.join_seed_nodes(seeds) for n in nodes))

            # Every node is Up, and every node knows every other node is Up.
            # The second half is the one worth asserting: a node that only
            # knew about itself would pass a weaker test.
            for node in nodes:
                assert node.status is MemberStatus.UP
                assert len(node.cluster.members) == NODES
                for other in nodes:
                    assert node.status_of(other.address) is MemberStatus.UP


async def test_every_node_computes_the_same_leader():
    with assert_no_leaked_tasks():
        async with cluster_of(NODES) as nodes:
            seeds = seeds_of(nodes)
            await asyncio.gather(*(n.cluster.join_seed_nodes(seeds) for n in nodes))

            await eventually(
                lambda: all(n.cluster.state.converged for n in nodes), within=5.0
            )

            leaders = {n.cluster.leader for n in nodes}
            assert len(leaders) == 1
            # Not an election: it is the first member in address order, which
            # every node can work out for itself from the same converged view.
            assert leaders == {min(n.address for n in nodes)}


async def test_a_cluster_converges_within_a_bounded_number_of_rounds():
    with assert_no_leaked_tasks():
        async with cluster_of(NODES) as nodes:
            seeds = seeds_of(nodes)
            await asyncio.gather(*(n.cluster.join_seed_nodes(seeds) for n in nodes))
            await eventually(
                lambda: all(n.cluster.state.converged for n in nodes), within=5.0
            )

            rounds = max(n.cluster.gossip_rounds for n in nodes)

            # Gossip spreads to one peer per round, so the bound is a
            # generous multiple of the nodes rather than a tight law. What it
            # catches is the failure that matters: a cluster that only
            # converges because something retries forever.
            assert rounds < NODES * 20


async def test_a_node_joins_a_cluster_that_is_already_running():
    with assert_no_leaked_tasks():
        async with cluster_of(3) as nodes:
            first, second, latecomer = nodes
            seeds = seeds_of([first, second])
            await asyncio.gather(
                first.cluster.join_seed_nodes(seeds),
                second.cluster.join_seed_nodes(seeds),
            )

            await latecomer.cluster.join_seed_nodes(seeds)

            assert latecomer.status is MemberStatus.UP
            await eventually(
                lambda: all(len(n.cluster.members) == 3 for n in nodes), within=5.0
            )
            # It was accepted after the other two, and the order members were
            # accepted in is what "oldest member" will mean.
            numbers = {m.address: m.up_number for m in first.cluster.members}
            assert numbers[latecomer.address] > numbers[first.address]


async def test_only_the_first_seed_may_form_a_cluster():
    with assert_no_leaked_tasks():
        async with cluster_of(2) as nodes:
            first, second = nodes
            seeds = seeds_of(nodes)

            # The second seed alone forms nothing, however long it waits. That
            # is the rule that stops a restart from founding a second cluster
            # beside the first one.
            with pytest.raises(ClusterError, match="did not reach Up"):
                await second.cluster.join_seed_nodes(
                    seeds, timeout=timedelta(milliseconds=500)
                )
            assert second.status is None

            # It was asking the whole time, so the moment the first seed forms
            # the cluster, it is let in with no further prompting.
            await first.cluster.join_seed_nodes(seeds)
            await eventually(lambda: second.status is MemberStatus.UP, within=5.0)


async def test_a_graceful_leave_reaches_removed_on_every_node():
    with assert_no_leaked_tasks():
        async with cluster_of(3) as nodes:
            seeds = seeds_of(nodes)
            await asyncio.gather(*(n.cluster.join_seed_nodes(seeds) for n in nodes))
            leaving, *staying = nodes

            await leaving.cluster.leave()

            assert leaving.status is MemberStatus.REMOVED
            for node in staying:
                await eventually(
                    _removed(node, leaving.address),
                    within=5.0,
                )
                # It is out of the live membership, which is what an
                # application reads.
                assert leaving.address not in [m.address for m in node.cluster.members]
                # And the tombstone stays behind it. Dropping the record would
                # let a peer holding an older view put the member back, since
                # a merge unions the members it is given.
                assert leaving.address in [
                    m.address for m in node.cluster.state.members
                ]


async def test_a_member_whose_system_terminates_leaves_first():
    with assert_no_leaked_tasks():
        async with cluster_of(3) as nodes:
            seeds = seeds_of(nodes)
            await asyncio.gather(*(n.cluster.join_seed_nodes(seeds) for n in nodes))
            leaving, *staying = nodes

            await leaving.system.terminate()

            assert leaving.status is MemberStatus.REMOVED
            for node in staying:
                await eventually(_removed(node, leaving.address), within=5.0)


async def test_every_member_may_leave_at_once():
    with assert_no_leaked_tasks():
        async with cluster_of(3) as nodes:
            seeds = seeds_of(nodes)
            await asyncio.gather(*(n.cluster.join_seed_nodes(seeds) for n in nodes))

            # The leader is removed with the others and stops, so it has to
            # tell them first. A leave that is not told raises at the timeout.
            await asyncio.gather(
                *(n.cluster.leave(timeout=timedelta(seconds=5)) for n in nodes)
            )

            assert {n.status for n in nodes} == {MemberStatus.REMOVED}


async def test_every_system_may_terminate_at_once():
    with assert_no_leaked_tasks():
        async with cluster_of(3) as nodes:
            seeds = seeds_of(nodes)
            await asyncio.gather(*(n.cluster.join_seed_nodes(seeds) for n in nodes))

            await asyncio.gather(*(n.system.terminate() for n in nodes))

            # A node that spent its shutdown deadline waiting is still exiting.
            assert {n.status for n in nodes} == {MemberStatus.REMOVED}


async def test_a_partitioned_member_shuts_down_without_waiting_on_a_leave(caplog):
    with assert_no_leaked_tasks():
        async with cluster_of(3, settings=WATCHFUL) as nodes:
            seeds = seeds_of(nodes)
            await asyncio.gather(*(n.cluster.join_seed_nodes(seeds) for n in nodes))
            *_, odd = nodes
            odd.faults.partition()
            await eventually(lambda: bool(odd.cluster.state.unreachable), within=5.0)

            with caplog.at_level(logging.WARNING):
                await asyncio.wait_for(odd.system.terminate(), timeout=1.0)

            assert "shutting down without leaving the cluster" in caplog.text
            assert odd.status is MemberStatus.UP


async def test_leaving_something_this_node_never_joined_says_so():
    with assert_no_leaked_tasks():
        async with cluster_of(1) as nodes:
            with pytest.raises(ClusterError, match="not a member"):
                await nodes[0].cluster.leave()


async def test_joining_with_no_seeds_says_so():
    with assert_no_leaked_tasks():
        async with cluster_of(1) as nodes:
            with pytest.raises(ClusterError, match="no seed nodes"):
                await nodes[0].cluster.join_seed_nodes([])


async def test_a_system_with_remoting_off_cannot_be_clustered():
    with assert_no_leaked_tasks():
        system = ActorSystem("solo")
        try:
            with pytest.raises(ClusterError, match="remoting switched off"):
                Cluster(system)
        finally:
            await system.terminate()


def test_a_seed_list_cannot_be_empty():
    # The daemon reads addresses[0] to decide whether it is the first seed,
    # the one node allowed to form a cluster alone. An empty list has no
    # answer to that, and it used to raise inside the daemon's receive loop
    # and stop it. Refusing where the message is built keeps the failure with
    # whoever wrote the list.
    with pytest.raises(ValidationError):
        Seeds(addresses=())


async def test_a_clustered_system_still_leaves_an_empty_registry_behind():
    # The daemon publishes a well-known name, which is an entry in the same
    # registry the leak checks read. It has to go when the actor does.
    with assert_no_leaked_tasks():
        async with cluster_of(2) as nodes:
            seeds = seeds_of(nodes)
            await asyncio.gather(*(n.cluster.join_seed_nodes(seeds) for n in nodes))
            for node in nodes:
                await node.system.terminate()

            for node in nodes:
                assert node.system.refs.paths() == ()
                # Read directly rather than only through lookup: the alias
                # lives in its own map, so this is the assertion that would
                # catch one left behind.
                assert node.system.refs.names() == ()
                assert node.system.refs.lookup(_daemon_path(node)) is None


async def test_a_restart_at_one_address_downs_the_incarnation_it_replaces():
    # The crash-and-restart path, which is the one a real deployment takes
    # most often. A killed node never says it is leaving, so its record sits
    # at Up with nothing behind it, and an Up member nobody can reach blocks
    # convergence: the leader stops accepting joins, leaves stop completing,
    # and the cluster quietly stops making progress. The address answering as
    # a new incarnation is what says the old one is gone.
    with assert_no_leaked_tasks():
        async with cluster_of(2) as nodes:
            first, second = nodes
            seeds = seeds_of([first])
            await asyncio.gather(
                first.cluster.join_seed_nodes(seeds),
                second.cluster.join_seed_nodes(seeds),
            )
            address = second.address
            killed = second.cluster.self_member
            assert killed is not None

            await second.system.terminate()
            async with replacement_for(second) as replacement:
                await replacement.cluster.join_seed_nodes(seeds)

                # Same address, different incarnation, which is the whole
                # reason a uid travels in the handshake.
                assert replacement.address == address
                back = replacement.cluster.self_member
                assert back is not None
                assert back.uid != killed.uid

                # The old incarnation is walked out: downed by the join,
                # because no downing strategy is configured here and nothing
                # else in this cluster may down a member, then removed by the
                # leader on the next converged round.
                await eventually(
                    lambda: _statuses_of(first, killed.uid) == [MemberStatus.REMOVED],
                    within=5.0,
                )
                # Asking about the address answers with the node that is
                # running, not with the tombstone behind it.
                current = first.cluster.state.member(address)
                assert current is not None
                assert current.uid == back.uid

                # And the view converges again, which it could not do while a
                # member that no longer exists was still Up.
                await eventually(lambda: first.cluster.state.converged, within=5.0)


async def test_a_node_may_rejoin_the_address_it_left():
    # A graceful leave leaves a tombstone behind, kept forever so that gossip
    # cannot resurrect the member. A process that comes back at that address
    # is a different incarnation, so it joins beside the tombstone instead of
    # being refused by it, and the tombstone is left alone: a record that is
    # already gone has nothing left to down.
    with assert_no_leaked_tasks():
        async with cluster_of(2) as nodes:
            first, second = nodes
            seeds = seeds_of([first])
            await asyncio.gather(
                first.cluster.join_seed_nodes(seeds),
                second.cluster.join_seed_nodes(seeds),
            )
            address = second.address
            left = second.cluster.self_member
            assert left is not None
            await second.cluster.leave()
            await eventually(
                lambda: first.status_of(address) is MemberStatus.REMOVED, within=5.0
            )
            await second.system.terminate()

            async with replacement_for(second) as replacement:
                await replacement.cluster.join_seed_nodes(seeds)

                assert replacement.status is MemberStatus.UP
                assert _statuses_of(first, left.uid) == [MemberStatus.REMOVED]
                current = first.cluster.state.member(address)
                assert current is not None
                assert current.uid != left.uid
                await eventually(lambda: first.cluster.state.converged, within=5.0)


async def test_a_join_claiming_a_high_status_is_admitted_as_joining():
    # The daemon publishes a well-known name, so any peer that can handshake
    # can send it a Join. Moving a member's status down the lattice raises,
    # so trusting the status on the wire let one message stop the daemon for
    # good: no more gossip, no more probing, and a node still in everybody
    # else's view.
    stranger = "tapio://sys@127.0.0.1:9"
    with assert_no_leaked_tasks():
        async with cluster_of(2, settings=WATCHFUL) as nodes:
            first, second = nodes
            await asyncio.gather(
                *(n.cluster.join_seed_nodes(seeds_of(nodes)) for n in nodes)
            )
            await eventually(
                lambda: all(n.cluster.state.converged for n in nodes), within=5.0
            )
            ref = await second.system.resolve(
                daemon_uri(first.address), expect=WireMessage
            )

            ref.tell(
                Join(member=Member(address=stranger, uid=9, status=MemberStatus.UP))
            )

            # A join means joining, whatever the joiner says about itself.
            await eventually(
                lambda: first.cluster.state.member(stranger) is not None, within=5.0
            )
            admitted = first.cluster.state.member(stranger)
            assert admitted is not None
            assert admitted.status is MemberStatus.JOINING

            # Still probing, which is the part that says the daemon survived.
            beats = first.cluster.heartbeats_sent
            await eventually(lambda: first.cluster.heartbeats_sent > beats, within=5.0)


async def test_a_join_naming_an_address_with_no_host_is_refused_on_the_wire():
    # `Join` is answered, so the joiner's address is dialled, and resolving an
    # address with no host raises rather than dead-lettering. Refusing it here
    # keeps it out of the state as well: an undialable member admitted before
    # the answer failed would have been gossiped to the whole cluster.
    with pytest.raises(ValidationError, match="no host to dial"):
        Join(member=Member(address="tapio://ghost", uid=1))


async def test_a_seed_with_no_host_to_dial_is_refused_at_the_call():
    # The same check on the way in from a configuration file rather than from
    # a socket. A seed nobody can dial is a typo, and saying so where the list
    # is passed beats a node that asks a seed forever and never joins.
    with assert_no_leaked_tasks():
        async with cluster_of(1) as (node,):
            with pytest.raises(ValidationError, match="no host to dial"):
                await node.cluster.join_seed_nodes(["tapio://ghost"])


async def test_a_peer_addresses_the_daemon_without_knowing_its_incarnation():
    # This is what makes a seed list usable: an address in a configuration
    # file names the daemon over there, and nothing else could.
    with assert_no_leaked_tasks():
        async with cluster_of(2) as nodes:
            first, second = nodes

            ref = await first.system.resolve(
                daemon_uri(second.address), expect=WireMessage
            )

            assert ref.path.uid == 0
            assert str(ref.path) == f"tapio://{second.system.name}/system/cluster"


def _statuses_of(node: Node, uid: int) -> list[MemberStatus]:
    """What one node believes about every record carrying an incarnation uid."""
    return [m.status for m in node.cluster.state.members if m.uid == uid]


def _daemon_path(node: Node) -> ActorPath:
    """The bare path the daemon publishes itself under."""
    return ActorPath.root(node.system.name).child("system").child("cluster")


async def test_a_node_that_left_cannot_join_again_as_itself():
    with assert_no_leaked_tasks():
        async with cluster_of(2) as nodes:
            seeds = seeds_of(nodes)
            await asyncio.gather(*(n.cluster.join_seed_nodes(seeds) for n in nodes))
            leaving = nodes[1]
            await leaving.cluster.leave()

            # Removed ranks above Up, so waiting for Up returned at once and
            # reported a member the cluster had written off.
            with pytest.raises(ClusterError, match="cannot rejoin as itself"):
                await leaving.cluster.join_seed_nodes(seeds)


async def test_a_peer_cannot_tell_a_member_to_leave():
    # The daemon is a well-known name, so any system that completes a
    # handshake can address it. Leaving is an operator's action, behind the
    # management port's token, and the wire must not offer it to anyone.
    with assert_no_leaked_tasks():
        async with cluster_of(3) as nodes:
            first, second, third = nodes
            await asyncio.gather(
                *(n.cluster.join_seed_nodes(seeds_of(nodes)) for n in nodes)
            )
            ref = await second.system.resolve(daemon_uri(first.address), expect=Leave)

            assert key_for_type(Leave) is None
            with pytest.raises(MessageEncodingError, match="no wire key"):
                ref.tell(Leave(address=third.address))
            assert first.status_of(third.address) is MemberStatus.UP


async def test_a_crashed_node_that_is_its_own_only_seed_rejoins():
    # The running cluster gossips to the address, so the new incarnation knows
    # better than to form a second cluster, and has no other seed to ask.
    with assert_no_leaked_tasks():
        async with cluster_of(2, settings=WATCHFUL) as nodes:
            first, second = nodes
            seeds = [first.address]
            await asyncio.gather(*(n.cluster.join_seed_nodes(seeds) for n in nodes))
            await eventually(lambda: second.cluster.state.converged, within=5.0)
            old = first.member

            # Cut off first, so it stops without the others hearing it leave.
            first.faults.partition()
            await first.system.terminate()
            async with replacement_for(first, settings=WATCHFUL) as replacement:
                await replacement.cluster.join_seed_nodes(
                    seeds, timeout=timedelta(seconds=5)
                )

                assert replacement.status is MemberStatus.UP
                await eventually(
                    lambda: _statuses_of(second, old.uid) == [MemberStatus.REMOVED],
                    within=5.0,
                )
