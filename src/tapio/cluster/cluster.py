"""Clustering, as an application sees it.

```python
system = ActorSystem("orders", TapioSettings(remote=RemoteSettings(bind_port=2551)))
cluster = Cluster(system)
await cluster.join_seed_nodes([
    "tapio://orders@10.0.0.1:2551",
    "tapio://orders@10.0.0.2:2551",
])
```

A cluster is started rather than configured, because joining takes a list of
seeds and happens after the system exists. Remoting is the exception: its port
has to be bound while the system is being constructed, since that is what
settles the canonical address before any ref can write itself down. A cluster
therefore requires a system that already has remoting on, and says so at
construction rather than at the first gossip round that goes nowhere.
"""

import asyncio
import ssl
from collections.abc import Sequence
from datetime import timedelta
from typing import Any, final

from tapio.actor.events import Subscription
from tapio.actor.mailbox import MailboxConfig
from tapio.actor.ref import ActorRef
from tapio.actor.shutdown import ShutdownPhase
from tapio.actor.system import ActorSystem
from tapio.cluster.daemon import DAEMON_NAME, ClusterDaemon
from tapio.cluster.downing import DownStrategy
from tapio.cluster.events import ClusterEvent
from tapio.cluster.gossip import Gossip
from tapio.cluster.management import (
    ClusterManagement,
    open_management_listener,
)
from tapio.cluster.member import Member, MemberStatus, rank_of, seniority
from tapio.cluster.messages import (
    ClusterDowned,
    ClusterMessage,
    Leave,
    Seeds,
    Subscribe,
    Unsubscribe,
)
from tapio.cluster.receptionist import BRIDGE_NAME, receptionist_bridge
from tapio.errors import ClusterError
from tapio.remote.address import Address
from tapio.remote.endpoint import RemoteEndpoint
from tapio.remote.transport import server_ssl_context
from tapio.settings import ClusterSettings, ManagementSettings

__all__ = ["Cluster"]

MANAGEMENT_NAME = "cluster-management"
"""What the management endpoint is called under `/system`."""


@final
class Cluster:
    """One node's membership in a cluster: how it joins, and what it sees."""

    def __init__(
        self,
        system: ActorSystem,
        settings: ClusterSettings | None = None,
        *,
        downing: DownStrategy | None = None,
        terminate_on_down: bool = False,
        management: ManagementSettings | None = None,
    ) -> None:
        """Start this node's cluster daemon, without joining anything yet.

        Args:
            system: The system to cluster. It must have remoting configured,
                since members address each other by their canonical addresses.
            settings: How often to gossip and how patient to be. The defaults
                when omitted.
            downing: What to do about an unreachable member. Omitted leaves one
                blocking convergence for ever, which is the safe default until
                an operator says how this cluster would rather resolve a split.
                Pass a strategy such as
                [KeepMajority][tapio.cluster.downing.KeepMajority] or
                [DownAll][tapio.cluster.downing.DownAll] to have the losing
                side downed and, for this node, to have it down itself.
            terminate_on_down: Whether to shut the whole system down when this
                node is downed, rather than leaving that to the application.
                A downed member may not rejoin as itself, so a service whose
                only reason to run was the cluster wants this. One that does
                other work leaves it off and awaits
                [when_downed][tapio.cluster.cluster.Cluster.when_downed]
                instead. It applies however this node was downed: by a
                strategy, or by an operator through the management port of
                any node, which works with no `downing` strategy configured.
            management: A small HTTP surface an operator reaches this node on,
                to read its membership or to ask it to let a member leave or
                down one. Off when omitted, like remoting: a port that can down
                a member is opened on purpose, not by default. The
                [tapio-cluster][tapio.cluster.cli] command speaks to it.

        Raises:
            ClusterError: If the system has remoting switched off, so it has
                no address other nodes could dial.
            InsecureRemoteConfig: If `management` would answer beyond loopback
                with no token, the same refusal remoting makes about a secret.
            OSError: If the management port cannot be bound, or its
                certificate or key cannot be loaded. Both are checked here,
                so a port that could never answer fails the construction.
        """
        endpoint = system.remote
        if endpoint is None:
            msg = (
                f"cannot cluster {system.name}: it has remoting switched off, so "
                "it has no address another node could dial. Pass "
                "TapioSettings(remote=RemoteSettings(...)) when building the system."
            )
            raise ClusterError(msg)
        self._system = system
        self._settings = settings if settings is not None else ClusterSettings()
        # Bound before the daemon is spawned so a management port configured to
        # listen to the world with no token fails the whole construction rather
        # than leaving a daemon running beside a bind that never happened.
        self._management_listener = (
            open_management_listener(management) if management is not None else None
        )
        try:
            # Loaded here, before the daemon exists, for the same reason the
            # port is bound here. A certificate that cannot be read used to
            # fail inside the management actor's accept task, where nobody
            # saw it, and the port stayed bound with nothing answering on it.
            management_ssl = (
                server_ssl_context(management.tls)
                if management is not None and management.tls is not None
                else None
            )
            self._build(
                system,
                endpoint,
                downing=downing,
                terminate_on_down=terminate_on_down,
                management=management,
                management_ssl=management_ssl,
            )
        except BaseException:
            # The port is bound by now, and nothing else holds a reference to
            # this half-built cluster to close it later. `bind_port` defaults to
            # a fixed 25530, so leaving it open means the next attempt fails to
            # bind and an operator reads "address already in use" instead of the
            # failure that actually happened.
            if self._management_listener is not None:
                self._management_listener.close()
            raise

    def _build(
        self,
        system: ActorSystem,
        endpoint: RemoteEndpoint,
        *,
        downing: DownStrategy | None,
        terminate_on_down: bool,
        management: ManagementSettings | None,
        management_ssl: ssl.SSLContext | None,
    ) -> None:
        """Finish construction, with the management port already bound.

        Split out so `__init__` has one place to close that socket if any of
        this raises. It mirrors
        [ActorSystem][tapio.actor.system.ActorSystem], which binds its remoting
        listener and then guards the rest of its construction the same way, and
        for the same reason.

        Args:
            system: The system being clustered.
            endpoint: Its remoting, which the daemon reaches peers through.
            downing: What to do about an unreachable member.
            terminate_on_down: Whether to shut the system down when this node
                is downed.
            management: The operator surface's settings, when one was asked for.
            management_ssl: The server context for the management port, when
                its settings carry certificates.
        """

        def relent(address: str) -> None:
            """Stop refusing a member remoting gave up on."""
            endpoint.clear_quarantine(Address.parse(address))

        def linked(address: str) -> bool:
            """Whether remoting already holds an association with a peer."""
            return endpoint.association_for(Address.parse(address)) is not None

        self._daemon = ClusterDaemon(
            address=str(system.address),
            uid=system.uid,
            refs=system.refs,
            events=system.events,
            settings=self._settings,
            relent=relent,
            linked=linked,
            now=system.dispatcher.now,
            strategy=downing,
        )
        self._ref: ActorRef[ClusterMessage] = system.spawn_system_actor(
            self._daemon.behavior(), DAEMON_NAME
        )
        # The receptionist on another member addresses this one by its bare
        # path, since gossip carries a member's address and no uid of any actor
        # on it. Published here, before this node joins, so it is already
        # reachable when the first member hears that this one is up.
        system.refs.register_well_known(system.receptionist)
        system.spawn_system_actor(
            receptionist_bridge(
                system.receptionist,
                sync_interval=self._settings.receptionist_sync_interval,
            ),
            BRIDGE_NAME,
            # Unbounded, like the receptionist it feeds. A membership event it
            # missed would never be sent again.
            MailboxConfig(),
        )
        self._management: ClusterManagement | None = None
        if self._management_listener is not None and management is not None:
            self._management = ClusterManagement(
                listener=self._management_listener,
                snapshot=self._snapshot,
                members=self._live_member_addresses,
                removed=self._was_removed,
                daemon=self._ref,
                dispatcher=system.dispatcher,
                token=management.token,
                ssl_context=management_ssl,
                address=self.address,
            )
            system.spawn_system_actor(self._management.behavior(), MANAGEMENT_NAME)
        self._downing = downing
        system.on_shutdown(
            ShutdownPhase.CLUSTER_LEAVE, "cluster-leave", self._leave_on_shutdown
        )
        self._down_watch: Subscription | None = None
        self._shutdown: asyncio.Task[None] | None = None
        if terminate_on_down:
            self._down_watch = self._terminate_when_downed()

    def _terminate_when_downed(self) -> Subscription:
        """Shut the system down the moment this node is downed.

        The daemon publishes
        [ClusterDowned][tapio.cluster.messages.ClusterDowned] from inside its
        own turn, so this cannot terminate inline: doing so would stop the
        daemon while it is mid publish. It spawns the shutdown as its own task
        instead, the same way a failure escalating past a guardian does, so the
        turn that decided to down this node finishes first. The task goes
        through the system's dispatcher and carries a name, so a shutdown that
        outlives the system is reported by name rather than as `Task-17`. It is
        held, since the event loop keeps only a weak reference to a task and
        would let an unheld shutdown be collected before it finished. Once
        fired this stops listening, because a system is downed once.

        Returns:
            The subscription, so construction can hold it.
        """
        system = self._system

        def shut_down(event: ClusterDowned) -> None:
            if self._down_watch is not None:
                self._down_watch.unsubscribe()
            system.log.warning("%s was downed, shutting the system down", event.address)
            self._shutdown = system.dispatcher.spawn_task(
                system.terminate(), name=f"tapio-cluster-shutdown:{system.name}"
            )

        return system.events.subscribe(ClusterDowned, shut_down)

    @property
    def address(self) -> str:
        """This node's canonical address, in the form members are named by."""
        return self._daemon.address

    @property
    def management_address(self) -> str | None:
        """Where an operator reaches this node, or `None` if management is off.

        The host and port actually bound, in `host:port` form, which is what a
        test that asked for port `0` reads to find the port it got.
        """
        if self._management_listener is None:
            return None
        host, port = self._management_listener.getsockname()[:2]
        # An IPv6 host carries colons of its own, so bracket it: the port is
        # what follows the last colon only when the host cannot hold one.
        return f"[{host}]:{port}" if ":" in host else f"{host}:{port}"

    @property
    def state(self) -> Gossip:
        """What this node currently believes about the cluster.

        A snapshot of a value, so reading it twice and comparing is a fair
        question to ask. It is this node's view and not the truth: another
        node may believe something newer, and convergence is the condition
        under which they are known to agree.
        """
        return self._daemon.state

    @property
    def self_member(self) -> Member | None:
        """This node as the cluster sees it, or `None` before it has joined."""
        return self._daemon.self_member

    @property
    def members(self) -> tuple[Member, ...]:
        """Every member that has not been downed or removed, in address order."""
        return self._daemon.state.alive

    @property
    def leader(self) -> str | None:
        """The address of the node allowed to act, as this node computes it."""
        return self._daemon.state.leader

    @property
    def gossip_rounds(self) -> int:
        """How many times this node has sent its view to a peer.

        One round is one peer, so this counts sends rather than messages
        multiplied by members. It is here because "how long did convergence
        take" is a question about rounds rather than about seconds.
        """
        return self._daemon.rounds

    @property
    def monitored(self) -> tuple[str, ...]:
        """The members this node watches, in address order.

        Every node sorts the member addresses, finds itself, and watches the
        few that follow it, so every member is watched by that many others
        however little traffic there is between them.
        """
        return self._daemon.monitored

    @property
    def heartbeats_sent(self) -> int:
        """How many probes this node has sent to the members it watches.

        One per watched member per round, which is what makes the traffic
        linear in the number of nodes rather than quadratic.
        """
        return self._daemon.heartbeats

    def members_with_role(self, role: str) -> tuple[Member, ...]:
        """The members that carry a role, oldest first.

        A role is what a node says it is for, fixed when it joined and part of
        what the cluster agreed on. Cluster-aware features filter on these:
        [ClusterSingleton][tapio.cluster.singleton.ClusterSingleton] places one
        instance among the members of a role, and a group router from
        [Routers.group][tapio.actor.router.Routers.group] spreads work over
        them.

        Ordered by `seniority`, the same definition of "oldest" the singleton
        and the downing strategies use, so taking the first is taking the same
        member they would.

        Args:
            role: The role to filter on.

        Returns:
            Every member that has not been downed or removed and carries the
            role, oldest first.
        """
        return tuple(
            sorted(
                (member for member in self.members if role in member.roles),
                key=seniority,
            )
        )

    def _snapshot(self) -> dict[str, Any]:
        """Render what this node believes as the data a JSON reply is built from.

        Read by the management endpoint from a connection task rather than from
        the daemon's own turn. That is safe because it reads an immutable gossip
        value and never awaits, so it runs whole between two of the daemon's
        turns and sees one consistent view. Removed members are left out: they
        are tombstones the operator has no action left to take on, and a status
        that never shrank would only grow.

        Returns:
            The node's address, who it computes as leader, whether its view has
            converged, and each member it still holds with its status, roles and
            reachability.
        """
        state = self._daemon.state
        unreachable = state.unreachable
        live = self._live_members(state)
        addresses = {member.address for member in live}
        members = [
            {
                "address": member.address,
                "uid": member.uid,
                "status": member.status.value,
                "roles": sorted(member.roles),
                "up_number": member.up_number,
                "reachable": member.address not in unreachable,
            }
            for member in live
        ]
        return {
            "address": self._daemon.address,
            "leader": state.leader,
            "converged": state.converged,
            "members": members,
            "unreachable": sorted(a for a in unreachable if a in addresses),
        }

    @staticmethod
    def _live_members(state: Gossip) -> list[Member]:
        """The members a node still holds, sorted by address, tombstones dropped.

        The one place that decides what counts as a member the operator can
        still act on, shared by the status a read renders and the membership a
        leave or a down is checked against, so the two never disagree about
        whether an address is known.

        Args:
            state: The gossip snapshot to read.

        Returns:
            Each member that is not `Removed`, ordered by address.
        """
        members = (
            state.member(address)
            for address in sorted({member.address for member in state.members})
        )
        return [
            member
            for member in members
            if member is not None and member.status is not MemberStatus.REMOVED
        ]

    def _live_member_addresses(self) -> frozenset[str]:
        """The addresses this node holds a live member record for.

        Read by the management endpoint the same way and between the same turns
        as [_snapshot][tapio.cluster.cluster.Cluster._snapshot], to answer a
        leave or a down for a member the node does not know with a `404`.
        """
        return frozenset(
            member.address for member in self._live_members(self._daemon.state)
        )

    def _was_removed(self) -> bool:
        """Whether this node has been removed from the cluster.

        A downed node that is not removed yet does not count: its daemon still
        runs, and what it is asked still travels as gossip.
        """
        me = self.self_member
        return me is not None and me.status is MemberStatus.REMOVED

    def subscribe(self, subscriber: ActorRef[Any], *events: type[ClusterEvent]) -> None:
        """Have cluster events delivered to an actor's mailbox.

        ```python
        cluster.subscribe(worker, MemberUp, MemberRemoved, UnreachableMember)
        ```

        The events are ordinary messages, so reacting to membership is
        behaviour switching and supervision like everything else. The
        subscriber must accept the events it asks for as part of its declared
        message type. One that cannot take an event it asked for is dropped,
        with a warning in the log. An adapter from
        [message_adapter][tapio.actor.context.ActorContext.message_adapter]
        works as a subscriber. It hears the current membership straight away,
        as the events that would have carried it, so an actor that subscribes
        after the cluster has formed still learns who is up before it hears the
        next change.

        A subscriber that stops is forgotten, because the daemon watches it, so
        [unsubscribe][tapio.cluster.cluster.Cluster.unsubscribe] is only for an
        actor that wants to keep running and stop listening. For an adapter the
        daemon watches the actor that owns it. A ref with nothing to watch,
        such as a dead-letter ref, is refused with a warning. So is a ref to
        an actor on another node: the subscriber must be a local actor,
        because cluster events do not cross a link. Each node delivers its
        own events to its own subscribers. Subscribing an actor again replaces
        what it asked for rather than doubling its events.

        Args:
            subscriber: The actor the events go to.
            events: Which event types to deliver, from
                [tapio.cluster.events][]. None given means every one of them.
        """
        self._ref.tell(Subscribe(subscriber=subscriber, events=events))

    def unsubscribe(self, subscriber: ActorRef[Any]) -> None:
        """Stop delivering cluster events to an actor that is still running.

        Harmless if the actor was not subscribed. An actor that stops is
        forgotten without this.

        Args:
            subscriber: The actor to forget.
        """
        self._ref.tell(Unsubscribe(subscriber=subscriber))

    async def join_seed_nodes(
        self,
        seeds: Sequence[str],
        *,
        timeout: timedelta | None = None,  # noqa: ASYNC109 - how long to wait to join
    ) -> Member:
        """Join the cluster the seeds are in, or form it if this is the first.

        Every node passes the same list in the same order. A node asks each
        seed to let it in, and keeps asking until it sees itself in the gossip
        that comes back, because a join is delivered at most once like every
        other message. The first seed in the list, and only the first, may
        form a new cluster, and only after
        [seed_form_after][tapio.settings.ClusterSettings.seed_form_after] in
        which it has heard from nobody. That is the rule that stops a restart
        from producing a second cluster beside the first.

        Args:
            seeds: The seed addresses, in their string form, in the order
                every node lists them. This node's own address may be in the
                list and is skipped.
            timeout: How long to wait to reach `Up`. The
                [join_timeout][tapio.settings.ClusterSettings.join_timeout]
                setting when omitted.

        Returns:
            This node's member record, once the leader has accepted it.

        Raises:
            ClusterError: If the seed list is empty, if this node has not
                reached `Up` within the timeout, or if it has been downed or
                removed. Timing out does not stop the node trying: it keeps
                asking, and the caller decides whether to keep waiting or to
                give up on the process. A downed or removed node cannot rejoin
                as itself at all, so restart the system to join as a new
                incarnation.
        """
        _refuse_a_rejoin(self.self_member)
        if not seeds:
            msg = (
                f"cannot join with no seed nodes: {self.address} would have "
                "nobody to ask. Pass the seed list every node uses, in the "
                "same order."
            )
            raise ClusterError(msg)
        self._ref.tell(Seeds(addresses=tuple(seeds)))
        patience = (timeout or self._settings.join_timeout).total_seconds()
        try:
            member = await self._until(MemberStatus.UP, patience)
        except TimeoutError:
            msg = (
                f"{self.address} did not reach Up within {patience:g}s. It is "
                "still asking the seeds. Either no seed is reachable, or the "
                "first seed has not formed the cluster yet and is not one of "
                "the nodes this one can see."
            )
            raise ClusterError(msg) from None
        # Waiting for Up returns for anything past it in the lattice, and
        # Down and Removed are past it. Neither is a member that joined.
        _refuse_a_rejoin(member)
        return member

    async def when_downed(self) -> None:
        """Wait until this node is downed.

        A downed member may not rejoin as itself, so the usual response is to
        shut the system down:

        ```python
        await cluster.when_downed()
        await system.terminate()
        ```

        Ending the process is left to the application on purpose, the same way
        [leave][tapio.cluster.cluster.Cluster.leave] leaves it, so a node that
        is only one part of a larger service decides for itself what a downing
        means for the rest of it.

        It returns once this node is downed, by a strategy on either side of a
        split or by an operator through any node's management port. That
        includes a node that hears of its downing only after the leader has
        removed it. It never returns for a node that leaves gracefully: leaving
        walks a member out through the lattice and is not a downing.
        """
        await self._daemon.downed.wait()

    async def leave(
        self,
        *,
        timeout: timedelta | None = None,  # noqa: ASYNC109 - how long to wait to leave
    ) -> None:
        """Leave the cluster gracefully, and wait to be written off.

        The member walks out through the lattice rather than vanishing:
        `Leaving`, then `Exiting` once every node has seen it, then `Removed`.
        Each step needs a converged view, so leaving takes as long as
        agreement takes, and every node ends up holding the same tombstone.

        The system is not terminated. Ending the process is the application's
        decision, and doing it here would take the choice away from a node
        that is only leaving one cluster.

        Args:
            timeout: How long to wait to reach `Removed`. The
                [leave_timeout][tapio.settings.ClusterSettings.leave_timeout]
                setting when omitted.

        Raises:
            ClusterError: If this node never joined, or if it has not been
                removed within the timeout.
        """
        if self.self_member is None:
            msg = f"cannot leave: {self.address} is not a member of any cluster"
            raise ClusterError(msg)
        patience = (timeout or self._settings.leave_timeout).total_seconds()
        self._ref.tell(Leave(address=self.address))
        try:
            await self._until(MemberStatus.REMOVED, patience)
        except TimeoutError:
            msg = (
                f"{self.address} asked to leave and was not removed within "
                f"{patience:g}s. Leaving needs a converged view at each step, "
                "so an unreachable member blocks it until somebody decides "
                "about that member."
            )
            raise ClusterError(msg) from None

    async def _leave_on_shutdown(self) -> None:
        """Leave gracefully as the system shuts down, if this node is a member.

        Run in the `CLUSTER_LEAVE` phase, before the actors stop. A graceful
        leave is what moves a singleton and the routers elsewhere before this
        node goes, where a node that just stopped would be seen as unreachable
        and, with a downing strategy, downed. A node that never joined, or that
        was already downed or removed, has nothing to leave. One that has left
        already waits only for its removal, which may be done.

        Leaving needs a converged view at each step. With no downing strategy,
        an unreachable member blocks convergence until it answers, so a leave
        started then could not finish within any deadline. It is skipped, with
        a warning, rather than spending the whole shutdown deadline waiting.
        With a strategy the leave is tried, since the strategy may resolve the
        member in time. A leave that does not finish is logged rather than
        raised, and the shutdown carries on. The shutdown deadline cancels a
        leave that is still waiting when it passes.
        """
        member = self.self_member
        if member is None or member.status in (MemberStatus.DOWN, MemberStatus.REMOVED):
            return
        unreachable = self.state.unreachable
        if unreachable and self._downing is None:
            self._system.log.warning(
                "shutting down without leaving the cluster: %s cannot be heard "
                "and no downing strategy is configured, so a leave could not finish",
                ", ".join(sorted(unreachable)),
            )
            return
        try:
            await self.leave()
        except ClusterError as error:
            self._system.log.warning("shutting down without a full leave: %s", error)

    async def _until(self, status: MemberStatus, within: float) -> Member:
        """Wait for this node's own status to reach a point in the lattice.

        Woken by the daemon rather than polled. What is waited for is a value
        that several messages move, but they all move it inside `_receive`,
        which settles the state before it returns, so one notification there
        covers every path by construction.

        Args:
            status: The status to wait for, or anything past it.
            within: How long to wait, in seconds.

        Returns:
            This node's member record.

        Raises:
            TimeoutError: If the status was not reached in time.
        """
        target = rank_of(status)
        changed = self._daemon.changed
        async with asyncio.timeout(within):
            while True:
                # Cleared before the state is read, not after waking. In this
                # order a turn that settles between the read and the wait sets
                # the event again and the wait returns at once. Clearing after
                # waking would drop that turn and leave this waiting out the
                # full timeout for something that already happened.
                changed.clear()
                member = self.self_member
                if member is not None and member.rank >= target:
                    return member
                await changed.wait()

    def __repr__(self) -> str:
        """Render this node's address and how many members it can see."""
        return f"Cluster({self.address}, members={len(self.members)})"


def _refuse_a_rejoin(member: Member | None) -> None:
    """Raise if this node's own member record says it can never be up again.

    Args:
        member: This node's own member record, if it has one.

    Raises:
        ClusterError: If the member is `Down` or `Removed`. Its daemon has
            stopped or is stopping, and the cluster will not take the same
            incarnation back.
    """
    if member is None or member.status not in (
        MemberStatus.DOWN,
        MemberStatus.REMOVED,
    ):
        return
    msg = (
        f"{member.address} is {member.status} and cannot rejoin as itself; "
        "restart the system to join as a new incarnation"
    )
    raise ClusterError(msg)
