"""What carries the receptionist across a cluster: membership, and a resync.

The receptionist lives in the actor package, and that package knows nothing
about clustering. This actor is the bridge between the two. It subscribes to
membership and tells this node's receptionist which members to sync with:

- [MemberUp][tapio.cluster.events.MemberUp] and
  [ReachableMember][tapio.cluster.events.ReachableMember] make a member one to
  sync with. The receptionist sends it this node's registrations and asks for
  the member's in return.
- [MemberRemoved][tapio.cluster.events.MemberRemoved] and
  [UnreachableMember][tapio.cluster.events.UnreachableMember] drop the
  member's providers at once. A member nobody can hear is not one to send work
  to, which is the same rule a group router follows.

It also ticks every
[receptionist_sync_interval][tapio.settings.ClusterSettings.receptionist_sync_interval]
and has the receptionist send its registrations to every member again. A send
is at-most-once, so an update lost with a link would otherwise stay lost until
the next change.

The [Cluster][tapio.cluster.cluster.Cluster] spawns this at `/system/
cluster-receptionist`, and publishes the receptionist as a well-known name, so
the receptionist on another member can address it by its bare path. That is the
same reason the cluster daemon is one: a member knows another member's address
from gossip, and nothing tells it the incarnation uid of an actor over there.
"""

from datetime import timedelta
from typing import Any, final

from tapio.actor.behavior import Behavior, Behaviors
from tapio.actor.context import ActorContext
from tapio.actor.receptionist import PeerJoined, PeerLeft, Resync
from tapio.actor.ref import ActorRef
from tapio.actor.timers import TimerScheduler
from tapio.cluster.daemon import start_subscribing, subscribe_when_ready
from tapio.cluster.events import (
    ClusterEvent,
    MemberRemoved,
    MemberUp,
    ReachableMember,
    UnreachableMember,
)
from tapio.message import Message

__all__ = ["BRIDGE_NAME", "receptionist_bridge"]

BRIDGE_NAME = "cluster-receptionist"
"""What the bridge is called under `/system`."""

_SUBSCRIBE_TIMER = "receptionist-subscribe"
_RESYNC_TIMER = "receptionist-resync"

_BRIDGE_EVENTS: tuple[type[ClusterEvent], ...] = (
    MemberUp,
    MemberRemoved,
    UnreachableMember,
    ReachableMember,
)


@final
class _Reconcile(Message):
    """Retry subscribing to the daemon until it has started."""


@final
class _Tick(Message):
    """Time to have the receptionist send its registrations again."""


_BridgeMessage = (
    MemberUp | MemberRemoved | UnreachableMember | ReachableMember | _Reconcile | _Tick
)


def receptionist_bridge(
    receptionist: ActorRef[Any], *, sync_interval: timedelta
) -> Behavior[_BridgeMessage]:
    """Build the actor that tells a receptionist about membership.

    Args:
        receptionist: This node's receptionist.
        sync_interval: How often the receptionist sends its registrations to
            every member, whether or not they changed.

    Returns:
        The behavior, to spawn once per clustered system.
    """

    def with_timers(timers: TimerScheduler[_BridgeMessage]) -> Behavior[_BridgeMessage]:
        def build(ctx: ActorContext[_BridgeMessage]) -> Behavior[_BridgeMessage]:
            here = str(ctx.self_ref.address)
            daemon: list[ActorRef[Any]] = []
            start_subscribing(timers, _SUBSCRIBE_TIMER, _Reconcile())
            timers.start_fixed_delay(_RESYNC_TIMER, _Tick(), sync_interval)

            async def on_message(
                ctx: ActorContext[_BridgeMessage], message: _BridgeMessage
            ) -> Behavior[_BridgeMessage]:
                match message:
                    case _Reconcile():
                        if not daemon:
                            found = await subscribe_when_ready(
                                ctx, timers, _SUBSCRIBE_TIMER, _BRIDGE_EVENTS
                            )
                            if found is not None:
                                daemon.append(found)
                    case _Tick():
                        receptionist.tell(Resync())
                    case MemberUp() | ReachableMember():
                        member = message.member
                        if member.address != here:
                            receptionist.tell(
                                PeerJoined(address=member.address, uid=member.uid)
                            )
                    case MemberRemoved() | UnreachableMember():
                        member = message.member
                        if member.address != here:
                            receptionist.tell(
                                PeerLeft(address=member.address, uid=member.uid)
                            )
                return Behaviors.same()

            return Behaviors.receive(on_message, _BridgeMessage)

        return Behaviors.setup(build)

    return Behaviors.with_timers(with_timers)
