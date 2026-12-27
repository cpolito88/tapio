"""The daemon's subscribe retry, its decisions, its events and whose claims it keeps."""

import asyncio
from typing import cast

import pytest

from tapio import Behavior, Behaviors, Message
from tapio.actor import ActorContext, ActorRef, ActorSystem
from tapio.actor.events import EventStream
from tapio.actor.timers import TimerScheduler
from tapio.cluster.clock import Ordering, VectorClock
from tapio.cluster.daemon import ClusterDaemon, start_subscribing, subscribe_when_ready
from tapio.cluster.downing import LeaseMajority, LocalLease
from tapio.cluster.events import ClusterEvent, MemberUp
from tapio.cluster.gossip import Gossip
from tapio.cluster.member import Member, MemberStatus
from tapio.cluster.messages import ClusterMessage, GossipEnvelope
from tapio.cluster.reachability import (
    Reachability,
    ReachabilityRecord,
    ReachabilityStatus,
)
from tapio.errors import RefResolutionError
from tapio.remote.registry import RefRegistry
from tapio.testkit import assert_no_leaked_tasks
from tests.cluster.conftest import QUICK, remoting, start_node
from tests.failures import eventually

KEY = "subscribe"

EVENTS: tuple[type[ClusterEvent], ...] = (MemberUp,)


class Tick(Message):
    """One retry, standing in for a caller's own reconcile message."""


class Watcher:
    """What a cluster-aware actor does on each tick, and what came of it."""

    def __init__(self) -> None:
        """Start with nothing tried and no daemon found."""
        self.ticks = 0
        self.daemon: ActorRef[ClusterMessage] | None = None
        self.retrying = True

    def behavior(self) -> Behavior[Tick]:
        """An actor that retries subscribing until the daemon answers."""

        def with_timers(timers: TimerScheduler[Tick]) -> Behavior[Tick]:
            def build(ctx: ActorContext[Tick]) -> Behavior[Tick]:
                start_subscribing(timers, KEY, Tick())

                async def on_message(
                    ctx: ActorContext[Tick], message: Tick
                ) -> Behavior[Tick]:
                    self.ticks += 1
                    if self.daemon is None:
                        self.daemon = await subscribe_when_ready(
                            ctx, timers, KEY, EVENTS
                        )
                    self.retrying = timers.is_active(KEY)
                    return Behaviors.same()

                return Behaviors.receive(on_message, Tick)

            return Behaviors.setup(build)

        return Behaviors.with_timers(with_timers)


async def test_a_node_with_no_cluster_keeps_retrying():
    with assert_no_leaked_tasks():
        system = ActorSystem("solo", remoting())
        watcher = Watcher()
        try:
            system.spawn(watcher.behavior(), name="watcher")
            # More than one tick, so the retry is still asking rather than
            # having given up on the first look.
            await eventually(lambda: watcher.ticks > 1)
        finally:
            await system.terminate()

    assert watcher.daemon is None
    assert watcher.retrying


async def test_the_retry_stops_once_the_subscription_lands():
    with assert_no_leaked_tasks():
        node = start_node("node1")
        watcher = Watcher()
        try:
            node.system.spawn(watcher.behavior(), name="watcher")
            await eventually(lambda: watcher.daemon is not None)
            settled = watcher.ticks
            # Long enough that a live retry would have ticked again.
            await asyncio.sleep(0.2)

            assert watcher.ticks == settled
            assert not watcher.retrying
        finally:
            await node.system.terminate()


A = "tapio://n@127.0.0.1:2551"
B = "tapio://n@127.0.0.1:2552"
C = "tapio://n@127.0.0.1:2553"
D = "tapio://n@127.0.0.1:2554"
E = "tapio://n@127.0.0.1:2555"
F = "tapio://n@127.0.0.1:2556"


def deciding_daemon(
    state: Gossip, lease: LocalLease
) -> tuple[ClusterDaemon, list[float]]:
    """D's daemon holding a given view, with a clock the test moves by hand."""
    clock = [0.0]
    daemon = ClusterDaemon(
        address=D,
        uid=1,
        refs=RefRegistry(),
        events=EventStream(),
        settings=QUICK,
        relent=lambda address: None,
        linked=lambda address: False,
        now=lambda: clock[0],
        strategy=LeaseMajority(lease=lease),
    )
    daemon._state = state
    return daemon, clock


def split(unreachable: list[str], *, seen: set[str]) -> Gossip:
    """Four members, as D sees them after a split that C has observed."""
    members = tuple(
        Member(address=address, uid=1, status=MemberStatus.UP, up_number=number)
        for number, address in enumerate([A, B, C, D], start=1)
    )
    records = tuple(
        ReachabilityRecord(
            observer=C, observed=address, status=ReachabilityStatus.UNREACHABLE
        )
        for address in unreachable
    )
    return Gossip(
        members=members,
        reachability=Reachability(records=records),
        seen=frozenset(seen),
    )


def status_of(daemon: ClusterDaemon, address: str) -> MemberStatus | None:
    """What a daemon's view holds a member at, if it holds it at all."""
    member = daemon.state.member(address)
    return member.status if member is not None else None


async def decide_after_the_window(daemon: ClusterDaemon, clock: list[float]) -> None:
    """Let D see the split, then hold it still for longer than `down_after`."""
    await daemon._down()
    clock[0] += QUICK.down_after.total_seconds() + 1
    await daemon._down()


async def test_a_view_its_side_has_not_seen_decides_nothing() -> None:
    # The split is {A, B} against {C, D}, and {A, B} took the lease under A's
    # name. D's view has only B unreachable, because nobody on its side
    # observes A. D would ask for the lease as A, be granted it, and down B.
    lease = LocalLease()
    await lease.acquire(A)
    daemon, clock = deciding_daemon(split([B], seen={C, D}), lease)

    await decide_after_the_window(daemon, clock)

    assert status_of(daemon, B) is MemberStatus.UP


async def test_a_view_its_side_has_seen_is_decided() -> None:
    lease = LocalLease()
    await lease.acquire(A)
    daemon, clock = deciding_daemon(split([A, B], seen={C, D}), lease)

    await decide_after_the_window(daemon, clock)

    assert status_of(daemon, C) is MemberStatus.DOWN
    assert status_of(daemon, D) is MemberStatus.DOWN


class _NoPeers:
    """A context that resolves nobody, so a daemon's answer goes nowhere."""

    async def resolve(self, uri: str, *, expect: object) -> object:
        raise RefResolutionError(f"{uri} is not resolved in this test")


def plain_daemon(*, uid: int, address: str = D) -> ClusterDaemon:
    """D's daemon, or another's, with no strategy and an empty view."""
    return ClusterDaemon(
        address=address,
        uid=uid,
        refs=RefRegistry(),
        events=EventStream(),
        settings=QUICK,
        relent=lambda address: None,
        linked=lambda address: False,
        now=lambda: 0.0,
    )


def view(*members: Member) -> Gossip:
    """A converged view of some members, led by D when nobody else can lead."""
    return Gossip(
        members=members,
        version=VectorClock().increment(D),
        seen=frozenset(member.address for member in members),
    )


def member(
    address: str, status: MemberStatus, *, uid: int = 1, up_number: int = 1
) -> Member:
    """One member record."""
    return Member(address=address, uid=uid, status=status, up_number=up_number)


def events_of(monkeypatch: pytest.MonkeyPatch, *views: Gossip) -> list[tuple[str, int]]:
    """The kind and member uid of every event D emits as its view moves on."""
    daemon = plain_daemon(uid=1)
    out: list[tuple[str, int]] = []

    def record(ctx: object, event: ClusterEvent) -> None:
        about = getattr(event, "member", None)
        if about is not None:
            out.append((type(event).__name__, about.uid))

    monkeypatch.setattr(daemon, "_deliver", record)
    # Only a daemon with a subscriber works out events.
    monkeypatch.setattr(daemon, "_subscribers", {"somebody": object()})
    daemon._state = views[0]
    for later in views[1:]:
        before = daemon._digest()
        daemon._state = later
        daemon._emit(None, before)  # type: ignore[arg-type]
    return out


LEAVES = (
    MemberStatus.UP,
    MemberStatus.LEAVING,
    MemberStatus.EXITING,
    MemberStatus.REMOVED,
)
IS_DOWNED = (MemberStatus.UP, MemberStatus.DOWN, MemberStatus.REMOVED)


@pytest.mark.parametrize("walk", [LEAVES, IS_DOWNED], ids=["leaves", "is-downed"])
@pytest.mark.parametrize(("old", "new"), [(5, 9), (9, 5)])
def test_a_removal_names_the_incarnation_that_was_removed(
    monkeypatch: pytest.MonkeyPatch,
    old: int,
    new: int,
    walk: tuple[MemberStatus, ...],
) -> None:
    # The address restarted once before, so it already has a tombstone.
    events = events_of(
        monkeypatch,
        *(
            view(
                member(D, MemberStatus.UP),
                member(A, MemberStatus.REMOVED, uid=old),
                member(A, status, uid=new),
            )
            for status in walk
        ),
    )

    assert [e for e in events if e[0] == "MemberRemoved"] == [("MemberRemoved", new)]


@pytest.mark.parametrize(("old", "new"), [(5, 9), (9, 5)])
def test_a_quick_restart_reports_the_old_incarnation_gone_before_the_new_one_up(
    monkeypatch: pytest.MonkeyPatch, old: int, new: int
) -> None:
    events = events_of(
        monkeypatch,
        view(member(D, MemberStatus.UP), member(A, MemberStatus.UP, uid=old)),
        view(
            member(D, MemberStatus.UP),
            member(A, MemberStatus.DOWN, uid=old),
            member(A, MemberStatus.JOINING, uid=new),
        ),
        view(
            member(D, MemberStatus.UP),
            member(A, MemberStatus.REMOVED, uid=old),
            member(A, MemberStatus.UP, uid=new),
        ),
    )

    assert events == [("MemberRemoved", old), ("MemberUp", new)]


def test_a_replacement_seen_only_once_it_is_up_is_still_reported_up(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Both incarnations are up in the two views this node saw, so comparing
    # the status alone would miss the newcomer.
    events = events_of(
        monkeypatch,
        view(member(D, MemberStatus.UP), member(A, MemberStatus.UP, uid=5)),
        view(
            member(D, MemberStatus.UP),
            member(A, MemberStatus.REMOVED, uid=5),
            member(A, MemberStatus.UP, uid=9),
        ),
    )

    assert events == [("MemberRemoved", 5), ("MemberUp", 9)]


def test_a_tombstone_from_before_this_node_joined_is_not_reported(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events = events_of(
        monkeypatch,
        Gossip(),
        view(
            member(A, MemberStatus.REMOVED, uid=5),
            member(B, MemberStatus.UP, uid=7),
            member(D, MemberStatus.JOINING),
        ),
    )

    assert events == [("MemberUp", 7)]


@pytest.mark.parametrize(
    ("others", "told"),
    [
        # Everybody left at once. Nobody will be there to ask afterwards.
        pytest.param(
            (member(A, MemberStatus.REMOVED), member(E, MemberStatus.EXITING)),
            {E},
            id="everybody-leaves",
        ),
        # The one that stays cannot finish the removal of a leader that is gone.
        pytest.param((member(E, MemberStatus.JOINING),), {E}, id="one-is-joining"),
        # A downed member is usually dead, so it is not dialled.
        pytest.param((member(A, MemberStatus.DOWN),), set(), id="one-is-down"),
    ],
)
def test_a_leader_that_removes_itself_tells_whoever_still_needs_to_know(
    others: tuple[Member, ...], told: set[str]
) -> None:
    daemon = plain_daemon(uid=1)
    daemon._state = view(member(D, MemberStatus.EXITING), *others)

    assert set(daemon._lead()) == told
    assert status_of(daemon, D) is MemberStatus.REMOVED


def test_a_leader_that_stays_tells_only_the_member_that_left() -> None:
    daemon = plain_daemon(uid=1)
    daemon._state = view(
        member(D, MemberStatus.UP),
        member(E, MemberStatus.EXITING),
        member(F, MemberStatus.UP),
    )

    assert daemon._lead() == (E,)


def after_a_restart_of_d(*, claimed_by_d: ReachabilityStatus) -> Gossip:
    """The view once D restarted, with a claim about B from D's old incarnation."""
    members = (
        Member(address=A, uid=1, status=MemberStatus.UP, up_number=1),
        Member(address=B, uid=1, status=MemberStatus.UP, up_number=2),
        Member(address=C, uid=1, status=MemberStatus.UP, up_number=3),
        Member(address=D, uid=1, status=MemberStatus.DOWN, up_number=4),
        Member(address=D, uid=2, status=MemberStatus.JOINING),
    )
    claim = ReachabilityRecord(observer=D, observed=B, status=claimed_by_d, version=3)
    return Gossip(
        members=members,
        reachability=Reachability(records=(claim,)),
        version=VectorClock().increment(A),
        seen=frozenset({A}),
    )


async def test_a_restarted_node_takes_back_the_claims_of_its_predecessor() -> None:
    daemon = plain_daemon(uid=2)
    gossip = after_a_restart_of_d(claimed_by_d=ReachabilityStatus.UNREACHABLE)

    await daemon._merge(_NoPeers(), GossipEnvelope(sender=A, gossip=gossip))  # type: ignore[arg-type]

    # The new incarnation never said B was unreachable, and nobody else can
    # take the old one's claim back.
    assert daemon.state.unreachable == frozenset()
    assert daemon.state.reachability.says(D, B) is ReachabilityStatus.REACHABLE
    # At a higher version, so it wins every merge.
    assert daemon.state.merge(gossip).unreachable == frozenset()


async def test_a_claim_this_incarnation_made_survives_a_merge() -> None:
    daemon = plain_daemon(uid=2)
    gossip = after_a_restart_of_d(claimed_by_d=ReachabilityStatus.UNREACHABLE)
    daemon._state = gossip
    daemon._observe(B, ReachabilityStatus.UNREACHABLE)

    await daemon._merge(_NoPeers(), GossipEnvelope(sender=A, gossip=gossip))  # type: ignore[arg-type]

    assert daemon.state.unreachable == frozenset({B})


def incarnations(daemon: ClusterDaemon, address: str) -> dict[int, MemberStatus]:
    """The status of every incarnation a daemon holds at an address, by uid."""
    return {m.uid: m.status for m in daemon.state.members if m.address == address}


async def hear(daemon: ClusterDaemon, sender: str, state: Gossip) -> None:
    """Have a daemon merge a peer's view."""
    await daemon._merge(
        cast(ActorContext[ClusterMessage], _NoPeers()),
        GossipEnvelope(sender=sender, gossip=state),
    )


@pytest.mark.parametrize("dead", [100, 300], ids=["lower-uid", "higher-uid"])
@pytest.mark.parametrize(
    "status", [MemberStatus.JOINING, MemberStatus.UP, MemberStatus.LEAVING]
)
async def test_a_node_downs_another_live_incarnation_of_its_address(
    dead: int, status: MemberStatus
) -> None:
    daemon = plain_daemon(uid=200)
    heard = view(
        member(A, MemberStatus.UP),
        member(D, MemberStatus.UP, uid=dead, up_number=2),
        member(D, status, uid=200, up_number=3),
    )

    await hear(daemon, A, heard)

    assert incarnations(daemon, D) == {dead: MemberStatus.DOWN, 200: status}
    assert incarnations(daemon, A) == {1: MemberStatus.UP}
    # A new version, which nobody else has seen yet, so the peers take it.
    assert daemon.state.version.compare(heard.version) is Ordering.AFTER
    assert daemon.state.seen == {D}


@pytest.mark.parametrize("status", [MemberStatus.DOWN, MemberStatus.REMOVED])
async def test_a_downed_node_leaves_its_replacement_alone(
    status: MemberStatus,
) -> None:
    # The downed node was cut off, not dead, and hears of it all afterwards.
    daemon = plain_daemon(uid=100)

    await hear(
        daemon,
        A,
        view(
            member(A, MemberStatus.UP),
            member(D, status, uid=100, up_number=2),
            member(D, MemberStatus.UP, uid=200, up_number=3),
        ),
    )

    assert incarnations(daemon, D) == {100: status, 200: MemberStatus.UP}


@pytest.mark.parametrize(("dead", "running"), [(100, 200), (200, 100)])
async def test_two_seeds_admitting_two_incarnations_end_with_one(
    dead: int, running: int
) -> None:
    ctx = cast(ActorContext[ClusterMessage], _NoPeers())
    first, second = plain_daemon(uid=1, address=A), plain_daemon(uid=1, address=B)
    first._state = second._state = view(
        member(A, MemberStatus.UP), member(B, MemberStatus.UP, up_number=2)
    )
    # The node dies after only one seed heard its join, and the other seed
    # hears from its replacement before the two seeds gossip.
    await first._admit(ctx, Member(address=D, uid=dead))
    await second._admit(ctx, Member(address=D, uid=running))
    nodes = [first, second, plain_daemon(uid=running)]

    async def gossip() -> None:
        for _ in range(8):
            for sender in nodes:
                for receiver in nodes:
                    if sender is not receiver:
                        await hear(receiver, sender.address, sender.state)
                        receiver._lead()

    await gossip()
    for node in nodes:
        assert node.state.converged
        assert incarnations(node, D) == {
            dead: MemberStatus.REMOVED,
            running: MemberStatus.UP,
        }

    # A leave asked for by address now reaches the one that is running.
    nodes[2]._start_leaving(D)
    await gossip()
    assert incarnations(first, D) == {
        dead: MemberStatus.REMOVED,
        running: MemberStatus.REMOVED,
    }
