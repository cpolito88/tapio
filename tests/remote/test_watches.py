"""The death watches an association keeps for its link."""

from typing import Any

from tapio.actor import ActorRef, ActorSystem
from tapio.actor.path import ActorPath
from tapio.remote.address import Address
from tapio.remote.codec import format_target, parse_target
from tapio.remote.transport import LinkFrame, Unwatch, Watch, WatcheeTerminated
from tapio.remote.watches import LinkWatches
from tests.failures import eventually
from tests.internals import cell_of, endpoint
from tests.remote.peers import GHOST, Tick, counting

WORKER = parse_target("ghost", "/user/worker#1")
"""An actor on the peer."""

THEIR_WATCHER = "/user/watcher#5"
"""A watcher on the peer, as the peer writes it."""


class LocalWatcher:
    """A local watcher that writes down what it is told."""

    def __init__(self) -> None:
        """Start having been told nothing."""
        self.path = parse_target("alpha", "/user/watcher#7")
        self.told: list[str] = []

    @property
    def address(self) -> Address:
        return Address(system="alpha")

    def notify_terminated(self, ref: ActorRef[Any]) -> None:
        self.told.append(f"{ref.path.name} terminated")

    def notify_unreachable(self, ref: ActorRef[Any], detail: str) -> None:
        self.told.append(f"{ref.path.name}: {detail}")


class Written(list[LinkFrame]):
    """The frames the watches queued for the peer."""

    def __call__(
        self,
        frame: LinkFrame,
        *,
        watchee: ActorPath | None = None,
        watcher: ActorPath | None = None,
    ) -> None:
        self.append(frame)


def watches_of(system: ActorSystem) -> tuple[LinkWatches, Written]:
    """The watches on one link of a system, and the frames they write."""
    written = Written()
    return LinkWatches(host=endpoint(system), peer=GHOST, write=written), written


async def test_settling_answers_every_local_watcher_once(alpha: ActorSystem):
    watches, _ = watches_of(alpha)
    watcher = LocalWatcher()
    watches.watch(WORKER, watcher)

    watches.settle("the link ended")
    watches.settle("again")

    assert watcher.told == ["worker: the link ended"]
    assert watches.is_settled
    assert watches.watching == ()


async def test_a_watch_made_after_settling_is_answered_and_not_sent(
    alpha: ActorSystem,
):
    watches, written = watches_of(alpha)
    watches.settle("the link ended")
    watcher = LocalWatcher()

    watches.watch(WORKER, watcher)

    assert len(watcher.told) == 1
    assert written == []
    assert watches.watching == ()


async def test_settling_releases_the_local_actors_the_peer_watched(
    alpha: ActorSystem,
):
    watches, written = watches_of(alpha)
    worker = alpha.spawn(counting([]), "worker")
    request = Watch(watchee=format_target(worker.path), watcher=THEIR_WATCHER)

    def held() -> tuple[int, int]:
        return len(watches.watched), len(cell_of(worker).watchers)

    watches.on_watch(request)
    assert held() == (1, 1)

    watches.settle("the link ended")
    assert held() == (0, 0)

    # The old link is still read until its actor stops. A watch that arrives
    # on it now would stay on the actor for good.
    watches.on_watch(request)
    assert held() == (0, 0)
    assert written == []


async def test_settling_while_an_actor_tells_its_watchers_reports_nothing_more(
    alpha: ActorSystem,
):
    # A report that cannot be queued closes the association, and that settles
    # the watches while the stopped actor still has watchers to tell.
    class Full(Written):
        def __call__(self, frame: LinkFrame, **_: ActorPath | None) -> None:
            self.append(frame)
            full.settle("the buffer is full")

    reported = Full()
    full = LinkWatches(host=endpoint(alpha), peer=GHOST, write=reported)
    worker = alpha.spawn(counting([]), "worker")
    for uid in (1, 2, 3):
        full.on_watch(
            Watch(watchee=format_target(worker.path), watcher=f"/user/watcher#{uid}")
        )

    worker.tell(Tick(n=-1))

    await eventually(lambda: alpha.refs.lookup(worker.path) is None)
    assert len(reported) == 1
    assert full.watched == ()


async def test_a_lost_watch_frame_answers_its_watcher_only_if_it_still_waits(
    alpha: ActorSystem,
):
    watches, written = watches_of(alpha)
    watcher = LocalWatcher()
    watches.watch(WORKER, watcher)
    watches.abandon(WORKER, watcher.path, "no room")
    watches.abandon(WORKER, watcher.path, "no room")
    assert watcher.told == ["worker: no room"]

    watches.watch(WORKER, watcher)
    watches.unwatch(WORKER, watcher)
    watches.unwatch(WORKER, watcher)
    watches.abandon(WORKER, watcher.path, "no room")

    assert watcher.told == ["worker: no room"]
    assert [type(frame) for frame in written] == [Watch, Watch, Unwatch]


async def test_a_report_from_the_peer_ends_the_watch(alpha: ActorSystem):
    watches, _ = watches_of(alpha)
    watcher = LocalWatcher()
    watches.watch(WORKER, watcher)

    report = WatcheeTerminated(
        watchee=format_target(WORKER), watcher=format_target(watcher.path)
    )
    watches.on_terminated(report)
    watches.settle("the link ended")

    assert watcher.told == ["worker terminated"]
