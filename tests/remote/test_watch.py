"""Watching an actor that lives on another system."""

import asyncio
import json

import pytest

from tapio import Behavior, Behaviors
from tapio.actor import ActorContext, ActorRef, ActorSystem
from tapio.actor.signals import Signal, Terminated
from tapio.remote.codec import encode
from tapio.remote.failure import PeerUnreachable
from tapio.remote.transport import framed
from tapio.testkit import TestProbe, assert_no_leaked_tasks, drop_links
from tests.failures import eventually
from tests.internals import cell_of
from tests.remote.peers import (
    Tick,
    counting,
    dial,
    held_closes,
    remoting,
    uri,
    watching,
)


async def test_watching_a_remote_actor_that_stops_delivers_terminated(
    alpha: ActorSystem, beta: ActorSystem
):
    seen: list[str] = []
    ticks: list[int] = []
    worker = beta.spawn(counting(ticks), "worker")
    remote = await alpha.resolve(uri(beta, worker), expect=Tick)
    watcher = alpha.spawn(watching(remote, seen), "watcher")

    # A negative tick stops it through its own behavior, so the peer really
    # does report a stop rather than a link that broke.
    remote.tell(Tick(n=-1))

    await eventually(lambda: seen == [f"terminated {worker.path}"])
    # The watcher is still running, which is what makes this a signal rather
    # than a failure that happened to look like one.
    watcher.tell(Tick(n=1))
    await eventually(lambda: seen[-1] == "tick 1")


async def test_watching_a_remote_actor_that_already_stopped_answers_at_once(
    alpha: ActorSystem, beta: ActorSystem
):
    seen: list[str] = []
    ticks: list[int] = []
    worker = beta.spawn(counting(ticks), "worker")
    address = uri(beta, worker)
    remote = await alpha.resolve(address, expect=Tick)
    remote.tell(Tick(n=-1))
    await eventually(lambda: beta.refs.lookup(worker.path) is None)

    alpha.spawn(watching(remote, seen), "watcher")

    # The uid is what makes this safe to answer: that incarnation is over, and
    # whoever holds the path next is a stranger to this watcher.
    await eventually(lambda: seen == [f"terminated {worker.path}"])


async def test_unwatching_a_remote_actor_releases_it_on_both_systems(
    alpha: ActorSystem, beta: ActorSystem
):
    seen: list[str] = []
    ticks: list[int] = []
    worker = beta.spawn(counting(ticks), "worker")
    remote = await alpha.resolve(uri(beta, worker), expect=Tick)
    watcher = alpha.spawn(watching(remote, seen), "watcher")
    await eventually(lambda: beta.remote.associations != ())  # type: ignore[union-attr]
    watched_side = beta.remote.association_for(alpha.address)  # type: ignore[union-attr]
    watching_side = alpha.remote.association_for(beta.address)  # type: ignore[union-attr]
    assert watched_side is not None
    assert watching_side is not None
    await eventually(lambda: watched_side.watched == (worker.path,))
    assert watching_side.watching == (worker.path,)

    # A negative tick makes the watcher withdraw, which has to be undone at
    # both ends: the watcher's own record here, and the watcher standing on
    # the real cell over there.
    watcher.tell(Tick(n=-1))

    await eventually(lambda: seen == ["unwatched"])
    await eventually(lambda: watched_side.watched == ())
    assert watching_side.watching == ()

    # And nothing is reported afterwards.
    remote.tell(Tick(n=-1))
    await eventually(lambda: beta.refs.lookup(worker.path) is None)
    assert seen == ["unwatched"]


async def test_killing_the_peer_system_terminates_every_watcher():
    with assert_no_leaked_tasks():
        seen: list[str] = []
        ticks: list[int] = []
        events: list[PeerUnreachable] = []
        alpha = ActorSystem("alpha", remoting())
        beta = ActorSystem("beta", remoting())
        alpha.events.subscribe(PeerUnreachable, events.append)
        try:
            worker = beta.spawn(counting(ticks), "worker")
            remote = await alpha.resolve(uri(beta, worker), expect=Tick)
            alpha.spawn(watching(remote, seen), "watcher")
            remote.tell(Tick(n=1))
            await eventually(lambda: ticks == [1])

            await beta.terminate()

            await eventually(lambda: seen == [f"terminated {worker.path}"])
            # A peer that stopped cleanly and one that died look the same from
            # here, so the event says the link ended and not why.
            await eventually(lambda: len(events) == 1)
            assert events[0].peer == str(beta.address)
            assert not events[0].quarantined
        finally:
            await alpha.terminate()
            await beta.terminate()


async def test_a_watch_leaves_nothing_behind_on_either_system():
    with assert_no_leaked_tasks():
        seen: list[str] = []
        ticks: list[int] = []
        alpha = ActorSystem("alpha", remoting())
        beta = ActorSystem("beta", remoting())
        try:
            worker = beta.spawn(counting(ticks), "worker")
            remote = await alpha.resolve(uri(beta, worker), expect=Tick)
            alpha.spawn(watching(remote, seen), "watcher")
            remote.tell(Tick(n=1))
            await eventually(lambda: ticks == [1])
            association = beta.remote.association_for(alpha.address)  # type: ignore[union-attr]
            assert association is not None
            await eventually(lambda: association.watched == (worker.path,))

            # The watch was registered on the real cell over there, so a
            # stopped association that forgot it would leave a watcher on a
            # live actor and nobody to answer it.
            await alpha.terminate()

            await eventually(lambda: association.watched == ())
            cell = beta.refs.lookup(worker.path)
            assert cell is not None
        finally:
            await alpha.terminate()
            await beta.terminate()


async def test_a_malformed_watch_frame_is_ignored_without_dropping_the_link(
    beta: ActorSystem,
):
    # The peer proved who it was in the handshake, so a frame it got wrong is
    # a bug over there rather than an attack. Dropping the link over one would
    # cost every other conversation on it.
    ticks: list[int] = []
    worker = beta.spawn(counting(ticks), "worker")
    link = await dial(beta)
    try:
        await link.write_frame(framed(json.dumps({"link": "watch"}).encode()))
        await link.write_frame(
            framed(json.dumps({"link": "something-newer", "x": 1}).encode())
        )
        await link.write_frame(encode(Tick(n=1), to=worker.path))

        await eventually(lambda: ticks == [1])
    finally:
        await link.close()


async def test_a_link_frame_that_is_not_json_is_ignored_without_dropping_the_link(
    beta: ActorSystem,
):
    # The sibling of the test above, for a body that never parsed rather than
    # one whose fields were wrong. `is_link_frame` matches on the `{"link":`
    # prefix without parsing, so a truncated body reaches the same handler, and
    # the peer that sent it has proved who it was just the same. Closing here
    # would end every watch across the link in both directions, dead-letter
    # what was queued and publish PeerUnreachable, over one bad frame.
    ticks: list[int] = []
    worker = beta.spawn(counting(ticks), "worker")
    link = await dial(beta)
    try:
        await link.write_frame(framed(b'{"link": not json'))
        await link.write_frame(framed(b'{"link": "watch", "watchee": '))
        await link.write_frame(encode(Tick(n=1), to=worker.path))

        # The tick crossing the same link is the proof it is still open.
        await eventually(lambda: ticks == [1])
    finally:
        await link.close()


def watching_two(
    first: ActorRef[Tick], second: ActorRef[Tick], seen: list[str]
) -> Behavior[Tick]:
    """An actor that watches two refs and records which node each signal names.

    A negative tick makes it stop watching the first one.
    """

    def build(ctx: ActorContext[Tick]) -> Behavior[Tick]:
        ctx.watch(first)
        ctx.watch(second)

        async def on_message(message: Tick) -> Behavior[Tick]:
            if message.n < 0:
                ctx.unwatch(first)
                seen.append("unwatched")
            return Behaviors.same()

        async def on_signal(ctx: ActorContext[Tick], signal: Signal) -> Behavior[Tick]:
            if isinstance(signal, Terminated):
                seen.append(f"terminated on {signal.ref.address}")
            return Behaviors.same()

        return Behaviors.receive_message(on_message, msg_type=Tick, on_signal=on_signal)

    return Behaviors.setup(build)


@pytest.mark.usefixtures("counted_uids")
async def test_two_peers_with_one_system_name_are_two_watchers():
    with assert_no_leaked_tasks():
        target = ActorSystem("target", remoting())
        # Two nodes of one deployment: the same system name, and the same
        # actors spawned in the same order, so the same paths, and with
        # counted uids the same uids too.
        east = ActorSystem("orders", remoting())
        west = ActorSystem("orders", remoting())
        try:
            ticks: list[int] = []
            worker = target.spawn(counting(ticks), "worker")
            seen_east: list[str] = []
            seen_west: list[str] = []
            from_east = await east.resolve(uri(target, worker), expect=Tick)
            from_west = await west.resolve(uri(target, worker), expect=Tick)
            watcher_east = east.spawn(watching(from_east, seen_east), "watcher")
            watcher_west = west.spawn(watching(from_west, seen_west), "watcher")
            assert watcher_east.path == watcher_west.path

            await eventually(lambda: len(cell_of(worker).watchers) == 2)

            from_east.tell(Tick(n=-1))

            await eventually(lambda: seen_east == [f"terminated {worker.path}"])
            await eventually(lambda: seen_west == [f"terminated {worker.path}"])
        finally:
            await west.terminate()
            await east.terminate()
            await target.terminate()


async def test_one_peer_unwatching_leaves_the_other_peers_watch():
    with assert_no_leaked_tasks():
        target = ActorSystem("target", remoting())
        east = ActorSystem("orders", remoting())
        west = ActorSystem("orders", remoting())
        try:
            ticks: list[int] = []
            worker = target.spawn(counting(ticks), "worker")
            seen_east: list[str] = []
            seen_west: list[str] = []
            from_east = await east.resolve(uri(target, worker), expect=Tick)
            from_west = await west.resolve(uri(target, worker), expect=Tick)
            watcher_east = east.spawn(watching(from_east, seen_east), "watcher")
            west.spawn(watching(from_west, seen_west), "watcher")
            await eventually(lambda: len(cell_of(worker).watchers) == 2)

            watcher_east.tell(Tick(n=-1))
            await eventually(lambda: len(cell_of(worker).watchers) == 1)
            from_west.tell(Tick(n=-1))

            await eventually(lambda: seen_west == [f"terminated {worker.path}"])
            assert seen_east == ["unwatched"]
        finally:
            await west.terminate()
            await east.terminate()
            await target.terminate()


@pytest.mark.usefixtures("counted_uids")
async def test_one_actor_watches_the_same_path_on_two_nodes_apart():
    with assert_no_leaked_tasks():
        hub = ActorSystem("hub", remoting())
        east = ActorSystem("orders", remoting())
        west = ActorSystem("orders", remoting())
        try:
            ticks: list[int] = []
            on_east = east.spawn(counting(ticks), "worker")
            on_west = west.spawn(counting(ticks), "worker")
            assert on_east.path == on_west.path
            first = await hub.resolve(uri(east, on_east), expect=Tick)
            second = await hub.resolve(uri(west, on_west), expect=Tick)
            seen: list[str] = []
            watcher = hub.spawn(watching_two(first, second, seen), "watcher")
            await eventually(lambda: len(cell_of(on_east).watchers) == 1)
            await eventually(lambda: len(cell_of(on_west).watchers) == 1)

            # Withdrawing the watch on east must withdraw that one, and not
            # the watch on west, which sits at the same path.
            watcher.tell(Tick(n=-1))
            await eventually(lambda: cell_of(on_east).watchers == ())
            assert len(cell_of(on_west).watchers) == 1

            on_east.tell(Tick(n=-1))
            await eventually(lambda: east.refs.lookup(on_east.path) is None)
            on_west.tell(Tick(n=-1))

            await eventually(
                lambda: seen == ["unwatched", f"terminated on {west.address}"]
            )
        finally:
            await west.terminate()
            await east.terminate()
            await hub.terminate()


@pytest.mark.usefixtures("counted_uids")
async def test_refs_to_one_path_on_two_nodes_are_told_apart():
    with assert_no_leaked_tasks():
        hub = ActorSystem("hub", remoting())
        east = ActorSystem("orders", remoting())
        west = ActorSystem("orders", remoting())
        try:
            ticks: list[int] = []
            on_east = east.spawn(counting(ticks), "worker")
            on_west = west.spawn(counting(ticks), "worker")
            first = await hub.resolve(uri(east, on_east), expect=Tick)
            second = await hub.resolve(uri(west, on_west), expect=Tick)
            assert first.path == second.path

            assert first != second
            assert len({first, second}) == 2

            probe: TestProbe[Tick] = TestProbe(hub, Tick)
            probe.watch(first)
            probe.watch(second)
            await eventually(lambda: len(cell_of(on_west).watchers) == 1)
            on_west.tell(Tick(n=-1))

            # The signal is about west, so it is not the one east's ref
            # expects, however alike the two paths are.
            with pytest.raises(AssertionError, match="expected Terminated"):
                await probe.expect_terminated(first)
        finally:
            await west.terminate()
            await east.terminate()
            await hub.terminate()


async def test_a_ref_resolved_after_its_actor_stopped_still_equals_the_live_one(
    alpha: ActorSystem,
):
    ticks: list[int] = []
    worker = alpha.spawn(counting(ticks), "worker")
    worker.tell(Tick(n=-1))
    await eventually(lambda: alpha.refs.lookup(worker.path) is None)

    # The same incarnation on the same node, so the same actor, although the
    # answer is now a dead-letter target.
    stale = await alpha.resolve(uri(alpha, worker), expect=Tick)

    assert stale == worker
    assert hash(stale) == hash(worker)


@pytest.mark.parametrize("dialler", ["closer", "watcher"])
@pytest.mark.parametrize("names", [("aaa", "zzz"), ("zzz", "aaa")])
async def test_a_redial_that_overtakes_the_old_close_does_not_lose_a_watch(
    names: tuple[str, str], dialler: str
):
    # The watched node ends its association and sends again before the watching
    # node sees the old socket close. The names decide which address sorts
    # lower, and so which end wins a dial.
    gate = asyncio.Event()
    with assert_no_leaked_tasks():
        closer = ActorSystem(names[0], remoting())
        watcher = ActorSystem(names[1], remoting())
        try:
            assert closer.remote is not None
            closer.remote.set_link_filter(held_closes(gate))
            seen: list[str] = []
            got: list[int] = []
            worker = closer.spawn(counting([]), "worker")
            sink = watcher.spawn(counting(got), "sink")
            to_sink = await closer.resolve(uri(watcher, sink), expect=Tick)
            to_worker = await watcher.resolve(uri(closer, worker), expect=Tick)
            first = to_sink if dialler == "closer" else to_worker
            first.tell(Tick(n=1))
            await eventually(
                lambda: (
                    bool(closer.remote and closer.remote.associations)
                    and bool(watcher.remote and watcher.remote.associations)
                )
            )
            watcher.spawn(watching(to_worker, seen), "watcher")
            await eventually(lambda: len(cell_of(worker).watchers) == 1)

            drop_links(closer)
            to_sink.tell(Tick(n=2))
            await asyncio.sleep(0.05)
            if (names, dialler) == (("zzz", "aaa"), "watcher"):
                # The watching node prefers the link it dialled, and declines
                # the redial until it sees that link close.
                assert 2 not in got
                gate.set()

            await eventually(lambda: 2 in got)
            await eventually(lambda: seen == [f"terminated {worker.path}"])
        finally:
            gate.set()
            await closer.terminate()
            await watcher.terminate()
