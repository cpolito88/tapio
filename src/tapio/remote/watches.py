"""The death watches that cross one link, in both directions.

An association holds a link, and it holds watches. The two follow different
clocks. A socket can be replaced under an association while the peer stays the
same process, and then every watch still stands. The watches end when the
association gives up on the peer, which is a decision and not a socket event.

So the watches are kept here, apart from the link. `LinkWatches` ends in one
way only, `settle`, which the association calls once, at the moment it decides
that the link is over. Nothing here waits for a socket or for an actor's turn.
"""

from typing import Any, Protocol

from tapio.actor.path import ActorPath
from tapio.actor.ref import ActorRef
from tapio.actor.watch import Watcher, WatchTarget
from tapio.remote.address import Address
from tapio.remote.codec import format_target, parse_target
from tapio.remote.transport import LinkFrame, Unwatch, Watch, WatcheeTerminated

__all__ = ["LinkWatches", "WatchFrameWriter", "WatchHost"]


class WatchHost(Protocol):
    """What the watches on a link need from the endpoint."""

    @property
    def address(self) -> Address:
        """This system's canonical address, which peers dial and refs write."""
        ...

    def lookup(self, path: ActorPath) -> ActorRef[Any] | None:
        """Find a live local actor by path and incarnation uid, for a watch."""
        ...

    def peer_ref(self, peer: Address, path: ActorPath) -> ActorRef[Any]:
        """Build a ref to an actor on a peer, to name it in a `Terminated`."""
        ...


class WatchFrameWriter(Protocol):
    """Queues a death-watch frame behind the traffic already on the link."""

    def __call__(
        self,
        frame: LinkFrame,
        *,
        watchee: ActorPath | None = None,
        watcher: ActorPath | None = None,
    ) -> None:
        """Queue one frame.

        Args:
            frame: The link frame.
            watchee: For a `Watch`, the actor on the peer being watched.
            watcher: For a `Watch`, the local actor watching it.
        """
        ...


class LinkWatches:
    """Every death watch between this system and one peer.

    It holds the local watchers of actors on the peer, and the watchers it
    registered on local actors for the peer. Neither may outlive the
    association, or a stopped link would leave watchers on live cells, and
    watchers waiting for a signal that nothing is left to send.
    """

    __slots__ = (
        "_host",
        "_peer",
        "_settled",
        "_watched_here",
        "_watching_there",
        "_write",
    )

    def __init__(
        self, *, host: WatchHost, peer: Address, write: WatchFrameWriter
    ) -> None:
        """Start with no watch in either direction.

        Args:
            host: The endpoint, which finds local actors and names remote ones.
            peer: The system on the other end of the link.
            write: Queues a frame for the peer.
        """
        self._host = host
        self._peer = peer
        self._write = write
        self._settled = False
        self._watching_there: dict[ActorPath, dict[ActorPath, Watcher]] = {}
        self._watched_here: dict[tuple[ActorPath, str], _PeerWatcher] = {}

    @property
    def peer(self) -> Address:
        """The system on the other end of the link."""
        return self._peer

    @property
    def is_settled(self) -> bool:
        """Whether every watch has been ended, and no new one is accepted."""
        return self._settled

    @property
    def watching(self) -> tuple[ActorPath, ...]:
        """The actors on the peer that something here is watching."""
        return tuple(self._watching_there)

    @property
    def watched(self) -> tuple[ActorPath, ...]:
        """The local actors the peer is watching, one entry per watch."""
        return tuple(watchee for watchee, _ in self._watched_here)

    def watch(self, watchee: ActorPath, watcher: Watcher) -> None:
        """Ask the peer to report when one of its actors stops.

        Args:
            watchee: The actor over there, uid included.
            watcher: What to tell when it stops, or when the peer goes out of
                reach, which from here look the same.
        """
        if self._settled:
            watcher.notify_unreachable(
                self._host.peer_ref(self._peer, watchee),
                f"the association with {self._peer} had already ended",
            )
            return
        self._watching_there.setdefault(watchee, {})[watcher.path] = watcher
        # A frame that cannot be queued, now or later while a link comes up,
        # comes back through `abandon`, which answers this watcher at once.
        self._write(
            Watch(
                watchee=format_target(watchee),
                watcher=format_target(watcher.path),
            ),
            watchee=watchee,
            watcher=watcher.path,
        )

    def unwatch(self, watchee: ActorPath, watcher: Watcher) -> None:
        """Withdraw a watch on an actor over there.

        Harmless if there was none. It does not retract a `Terminated` that is
        already on its way, since by then it is as true as it was going to be.

        Args:
            watchee: The actor over there.
            watcher: Who was watching.
        """
        if self._forget(watchee, watcher.path) is None:
            return
        self._write(
            Unwatch(
                watchee=format_target(watchee),
                watcher=format_target(watcher.path),
            )
        )

    def abandon(self, watchee: ActorPath, watcher: ActorPath, detail: str) -> None:
        """Answer a local watcher whose `Watch` frame never reached the peer.

        The peer never registered the watch, so nothing will come back for it.
        The watcher is told at once, as if the peer had gone. Harmless if the
        watch was withdrawn or answered while the frame waited.

        Args:
            watchee: The actor over there.
            watcher: The local actor that was watching it.
            detail: Why the frame was lost.
        """
        waiting = self._forget(watchee, watcher)
        if waiting is not None:
            waiting.notify_unreachable(self._host.peer_ref(self._peer, watchee), detail)

    def on_watch(self, request: Watch) -> None:
        """Register a peer's watch on one of this system's actors.

        Args:
            request: The frame the peer sent.
        """
        if self._settled:
            # The old link can still be read for a while after the
            # association is over. A watch registered now would never be
            # released, and the peer is told when it sees the link end.
            return
        watchee = parse_target(self._host.address.system, request.watchee)
        ref = self._host.lookup(watchee)
        target = ref.watch_target() if ref is not None else None
        if target is None or not target.is_alive:
            # Nothing there, or a uid whose incarnation is over. Answering at
            # once is what makes watching a stopped actor the same call as
            # watching a live one.
            self._write(
                WatcheeTerminated(watchee=request.watchee, watcher=request.watcher)
            )
            return
        key = (watchee, request.watcher)
        if key in self._watched_here:
            return
        proxy = _PeerWatcher(
            watches=self,
            target=target,
            watchee=watchee,
            watcher=parse_target(self._peer.system, request.watcher),
            reply_to=request.watcher,
        )
        self._watched_here[key] = proxy
        target.add_watcher(proxy)

    def on_unwatch(self, request: Unwatch) -> None:
        """Withdraw a peer's watch on one of this system's actors.

        Args:
            request: The frame the peer sent.
        """
        watchee = parse_target(self._host.address.system, request.watchee)
        proxy = self._watched_here.pop((watchee, request.watcher), None)
        if proxy is not None:
            proxy.release()

    def on_terminated(self, report: WatcheeTerminated) -> None:
        """Tell the local watchers that an actor on the peer has stopped.

        Args:
            report: The frame the peer sent.
        """
        watchee = parse_target(self._peer.system, report.watchee)
        watchers = self._watching_there.pop(watchee, {})
        ref = self._host.peer_ref(self._peer, watchee)
        for watcher in list(watchers.values()):
            watcher.notify_terminated(ref)

    def report_terminated(self, watchee: ActorPath, watcher: str) -> None:
        """Tell the peer that one of this system's actors has stopped.

        Args:
            watchee: The actor that stopped, in this system's path space.
            watcher: The peer's watcher path, exactly as the peer wrote it.
        """
        if self._watched_here.pop((watchee, watcher), None) is None:
            # Settled while the actor was telling its watchers. The peer
            # learns it from the link ending.
            return
        self._write(WatcheeTerminated(watchee=format_target(watchee), watcher=watcher))

    def settle(self, detail: str) -> None:
        """End every watch on this link, in both directions, once.

        Local watchers are told the actor they were watching is beyond reach.
        That may be false: the peer could be alive on the other side of a
        partition. It is still the only answer a single node can give, and
        saying nothing would leave a supervisor waiting forever on a signal
        that is not coming.

        Args:
            detail: Why the peer is considered gone.
        """
        if self._settled:
            return
        self._settled = True
        watched, self._watched_here = self._watched_here, {}
        for proxy in watched.values():
            proxy.release()
        watching, self._watching_there = self._watching_there, {}
        for watchee, watchers in watching.items():
            ref = self._host.peer_ref(self._peer, watchee)
            for watcher in watchers.values():
                watcher.notify_unreachable(ref, detail)

    def _forget(self, watchee: ActorPath, watcher: ActorPath) -> Watcher | None:
        """Drop one local watcher of an actor over there, and return it."""
        watchers = self._watching_there.get(watchee, {})
        dropped = watchers.pop(watcher, None)
        if dropped is not None and not watchers:
            del self._watching_there[watchee]
        return dropped

    def __repr__(self) -> str:
        """Render the peer and how many watches there are each way."""
        return (
            f"LinkWatches({str(self._peer)!r}, "
            f"watching={len(self._watching_there)}, watched={len(self._watched_here)})"
        )


class _PeerWatcher:
    """A watch a peer holds on one of this system's actors.

    It stands in the cell's watcher map exactly as a local watcher does, and
    turns the death it is told about into a frame. Keyed by the peer's address
    and its own watcher path, so two peers watching the same actor are two
    watchers even when they share a system name, and one peer watching twice
    is one.
    """

    __slots__ = ("_reply_to", "_target", "_watchee", "_watcher", "_watches")

    def __init__(
        self,
        *,
        watches: LinkWatches,
        target: WatchTarget,
        watchee: ActorPath,
        watcher: ActorPath,
        reply_to: str,
    ) -> None:
        """Bind a proxy to the watch it stands for.

        Args:
            watches: The book this watch is in, which reports over the link.
            target: The local actor being watched, so the watch can be undone.
            watchee: That actor's path, as the report names it.
            watcher: The peer's watcher path, which is this proxy's key.
            reply_to: The peer's watcher path exactly as the peer wrote it,
                since that is what it expects to see come back.
        """
        self._watches = watches
        self._target = target
        self._watchee = watchee
        self._watcher = watcher
        self._reply_to = reply_to

    @property
    def address(self) -> Address:
        """The peer the watcher runs on, which is half of this proxy's key."""
        return self._watches.peer

    @property
    def path(self) -> ActorPath:
        """The peer's watcher path, which is the other half of the key."""
        return self._watcher

    def notify_terminated(self, ref: ActorRef[Any]) -> None:
        """Report the death across the link."""
        self._watches.report_terminated(self._watchee, self._reply_to)

    def notify_unreachable(self, ref: ActorRef[Any], detail: str) -> None:
        """Do nothing, because this watcher is on a local actor.

        A local actor never becomes unreachable to the system running it. The
        method exists so that a proxy is a `Watcher` like any other.
        """

    def release(self) -> None:
        """Stop watching, because the watch or the link is over."""
        self._target.remove_watcher(self)

    def __repr__(self) -> str:
        """Render both ends of the watch this proxy stands for."""
        return f"_PeerWatcher({str(self._watchee)!r}, for {str(self._watcher)!r})"
