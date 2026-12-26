"""Where a split runs, decided by real daemons over a network and clock of our own."""

import random
from collections import deque
from collections.abc import Callable
from typing import Any

import pytest

from tapio.actor.events import EventStream
from tapio.cluster import (
    DownAll,
    DownStrategy,
    KeepMajority,
    KeepOldest,
    LeaseMajority,
    LocalLease,
    MemberStatus,
    StaticQuorum,
)
from tapio.cluster.daemon import ClusterDaemon
from tapio.cluster.messages import FormTick, HeartbeatTick, JoinTick, Seeds, Tick
from tapio.remote.registry import RefRegistry
from tapio.testkit import IsolatedClusterSettings

SETTINGS = IsolatedClusterSettings()


class _Timers:
    """Timers that never fire: the network says when each daemon ticks."""

    def start_fixed_delay(self, *args: Any, **kwargs: Any) -> None:
        """Do nothing."""

    def start_single(self, *args: Any, **kwargs: Any) -> None:
        """Do nothing."""

    def cancel(self, key: str) -> None:
        """Do nothing."""

    def cancel_all(self) -> None:
        """Do nothing."""


class _Peer:
    """A ref to another daemon, and the context that resolves one."""

    def __init__(self, network: "Network", here: int, there: int = 0) -> None:
        """Send from one daemon to another."""
        self.network, self.here, self.there = network, here, there

    async def resolve(self, uri: str, *, expect: object) -> "_Peer":
        """Find the daemon by its port, which is its number."""
        there = int(uri.removesuffix("/system/cluster").rsplit(":", 1)[1])
        return _Peer(self.network, self.here, there)

    def tell(self, message: object) -> None:
        """Queue a message, unless the link is cut."""
        if frozenset((self.here, self.there)) not in self.network.cuts:
            self.network.queue.append((self.there, message))


class Network:
    """Daemons numbered from 1, the links cut between them, and one clock."""

    def __init__(self, strategy: DownStrategy, *, seed: int = 7) -> None:
        """Start with no daemons, and nothing cut."""
        self.strategy = strategy
        self.clock = 0.0
        self.cuts: set[frozenset[int]] = set()
        self.queue: deque[tuple[int, Any]] = deque()
        self.daemons: dict[int, ClusterDaemon] = {}
        self.random = random.Random(seed)

    async def start(self, count: int) -> None:
        """Start this many more daemons, and let the cluster settle."""
        for _ in range(count):
            number = len(self.daemons) + 1
            await self.launch(number, uid=number)
            await self.give(number, FormTick() if number == 1 else JoinTick())
            await self.run(60, until=lambda: self.up() == list(self.daemons))
        assert self.up() == list(self.daemons)

    async def launch(self, number: int, *, uid: int) -> None:
        """Start one daemon, in place of an earlier one at that number if any."""
        self.daemons[number] = ClusterDaemon(
            address=f"tapio://n@127.0.0.1:{number}",
            uid=uid,
            refs=RefRegistry(),
            events=EventStream(),
            settings=SETTINGS,
            relent=lambda address: None,
            linked=lambda address: True,
            now=lambda: self.clock,
            strategy=self.strategy,
            choose=self.random.choice,
        )
        await self.give(number, Seeds(addresses=("tapio://n@127.0.0.1:1",)))

    async def give(self, number: int, message: Any) -> None:
        """Hand one daemon a message, as its mailbox would."""
        ctx: Any = _Peer(self, number)
        timers: Any = _Timers()
        await self.daemons[number]._receive(ctx, timers, message)

    async def run(
        self, seconds: int, until: Callable[[], bool] = lambda: False
    ) -> None:
        """Let time pass, one gossip round and one probe a second."""
        for _ in range(seconds):
            if until():
                return
            self.clock += 1.0
            for number, daemon in self.daemons.items():
                if not daemon.joined:
                    await self.give(number, JoinTick())
                await self.give(number, Tick())
                await self.give(number, HeartbeatTick())
            while self.queue:
                await self.give(*self.queue.popleft())

    def cut(self, left: set[int], right: set[int]) -> None:
        """Cut every link between two groups."""
        self.cuts |= {frozenset((a, b)) for a in left for b in right}

    def up(self) -> list[int]:
        """The daemons that hold themselves `Up`."""
        return [
            number
            for number, daemon in self.daemons.items()
            if daemon.self_member and daemon.self_member.status is MemberStatus.UP
        ]

    def claimed(self, number: int) -> set[int]:
        """The daemons one daemon's view holds as unreachable."""
        gone = self.daemons[number].state.unreachable
        return {int(address.rsplit(":", 1)[1]) for address in gone}


STRATEGIES: list[Callable[[], DownStrategy]] = [
    KeepMajority,
    KeepOldest,
    lambda: StaticQuorum(size=3),
    lambda: LeaseMajority(lease=LocalLease()),
]
NAMES = ["majority", "oldest", "quorum", "lease"]

LONG = 60
"""Seconds enough to notice a silence, wait out `down_after`, and decide."""


@pytest.mark.parametrize("strategy", STRATEGIES, ids=NAMES)
async def test_a_partition_that_arrives_in_two_steps_leaves_one_side_up(
    strategy: Callable[[], DownStrategy],
):
    network = Network(strategy())
    await network.start(5)

    # 4 and 5 hear that 1 cannot reach them, and are then cut off for good. So
    # their view holds a claim about themselves that nobody can take back.
    network.cut({1}, {4, 5})
    await network.run(LONG, until=lambda: network.claimed(4) >= {4, 5})
    assert network.claimed(4) >= {4, 5}
    network.cut({2, 3}, {4, 5})
    await network.run(LONG)

    if isinstance(network.strategy, LeaseMajority):
        # The lease goes to whichever side settles first, and to one only.
        assert network.up() in ([1, 2, 3], [4, 5])
    else:
        assert network.up() == [1, 2, 3]


@pytest.mark.parametrize("strategy", [*STRATEGIES, DownAll], ids=[*NAMES, "all"])
async def test_one_broken_link_downs_nobody(strategy: Callable[[], DownStrategy]):
    network = Network(strategy())
    await network.start(4)

    network.cut({1}, {4})
    await network.run(LONG)

    assert network.up() == [1, 2, 3, 4]
    assert network.claimed(2) == {1, 4}


@pytest.mark.parametrize("seed", range(20))
async def test_a_cluster_of_three_rides_out_a_broken_link_through_many_changes(
    seed: int,
):
    # 3 hears 1 only through 2, and has `down_after` to do it, after every
    # change. Gossip that picks its targets blindly is too slow for that.
    network = Network(KeepMajority(), seed=seed)
    await network.start(3)
    network.cut({1}, {3})
    await network.run(LONG)

    two = network.daemons[2]
    for seconds in [3, 10] * 5:
        two._state = two.state.bumped_by(two.address)
        await network.run(seconds)

    assert network.up() == [1, 2, 3]


async def test_a_view_that_keeps_changing_beside_a_broken_link_downs_nobody():
    # Each change, a join for example, empties the seen set. For a moment a
    # healthy member has not seen the view and is claimed. That must not count
    # as a settled split, however long ago the claim was made.
    network = Network(DownAll())
    await network.start(4)
    network.cut({1}, {4})
    await network.run(LONG)

    one = network.daemons[1]
    for seconds in [1, 2, 3, 4] * 5:
        one._state = one.state.bumped_by(one.address)
        await network.run(seconds)

    assert network.up() == [1, 2, 3, 4]


async def test_a_member_that_restarts_away_from_its_seed_does_not_block_its_side():
    # 5 is back, and its only seed is across the split. It asks the members it
    # hears from instead, so its side can still decide.
    network = Network(KeepMajority())
    await network.start(5)
    network.cut({1}, {2, 3, 4, 5})
    await network.launch(5, uid=50)

    await network.run(LONG)

    assert network.up() == [2, 3, 4, 5]
