"""tapio: a Pekko-inspired actor toolkit for Python.

Local, typed, asyncio-native actors with supervision, and Pydantic models
throughout.
"""

from tapio.actor.behavior import AbstractBehavior, Behavior, Behaviors
from tapio.actor.context import ActorContext
from tapio.actor.dead_letters import DeadLetter, DeadLetterReason
from tapio.actor.events import EventStream, Subscription
from tapio.actor.mailbox import MailboxConfig, OverflowStrategy
from tapio.actor.path import ActorPath
from tapio.actor.receptionist import (
    Deregistered,
    Listing,
    Receptionist,
    Registered,
    ServiceKey,
)
from tapio.actor.ref import ActorRef
from tapio.actor.router import RoundRobin, Routers, RoutingStrategy
from tapio.actor.shutdown import ShutdownPhase
from tapio.actor.signals import ChildFailed, PostStop, PreRestart, Signal, Terminated
from tapio.actor.stash import StashBuffer
from tapio.actor.supervision import Backoff, Decision, SupervisorStrategy
from tapio.actor.system import ActorSystem
from tapio.actor.timers import TimerScheduler
from tapio.errors import (
    ActorNameError,
    ActorSystemTerminating,
    AskTargetTerminated,
    AskTargetUnreachable,
    AskTimeoutError,
    AskTypeError,
    BehaviorRegistrationError,
    BehaviorTypeError,
    ClusterError,
    FrameTooLargeError,
    HandshakeError,
    InsecureRemoteConfig,
    MailboxFullError,
    MessageDecodingError,
    MessageEncodingError,
    MessageRegistrationError,
    MessageTypeError,
    RefResolutionError,
    StashOverflowError,
    TapioError,
    WatchError,
)
from tapio.message import Message
from tapio.remote.address import Address
from tapio.remote.failure import PeerReachable, PeerUnreachable
from tapio.remote.registry import register_message
from tapio.remote.spawner import (
    NoArgs,
    Spawn,
    Spawned,
    SpawnFailed,
    SpawnFailure,
    SpawnReply,
    remote_behavior,
    spawner,
)
from tapio.settings import (
    ClusterSettings,
    ManagementSettings,
    RemoteSettings,
    TapioSettings,
    TLSSettings,
)
from tapio.version import __version__

__all__ = [
    "AbstractBehavior",
    "ActorContext",
    "ActorNameError",
    "ActorPath",
    "ActorRef",
    "ActorSystem",
    "ActorSystemTerminating",
    "Address",
    "AskTargetTerminated",
    "AskTargetUnreachable",
    "AskTimeoutError",
    "AskTypeError",
    "Backoff",
    "Behavior",
    "BehaviorRegistrationError",
    "BehaviorTypeError",
    "Behaviors",
    "ChildFailed",
    "ClusterError",
    "ClusterSettings",
    "DeadLetter",
    "DeadLetterReason",
    "Decision",
    "Deregistered",
    "EventStream",
    "FrameTooLargeError",
    "HandshakeError",
    "InsecureRemoteConfig",
    "Listing",
    "MailboxConfig",
    "MailboxFullError",
    "ManagementSettings",
    "Message",
    "MessageDecodingError",
    "MessageEncodingError",
    "MessageRegistrationError",
    "MessageTypeError",
    "NoArgs",
    "OverflowStrategy",
    "PeerReachable",
    "PeerUnreachable",
    "PostStop",
    "PreRestart",
    "Receptionist",
    "RefResolutionError",
    "Registered",
    "RemoteSettings",
    "RoundRobin",
    "Routers",
    "RoutingStrategy",
    "ServiceKey",
    "ShutdownPhase",
    "Signal",
    "Spawn",
    "SpawnFailed",
    "SpawnFailure",
    "SpawnReply",
    "Spawned",
    "StashBuffer",
    "StashOverflowError",
    "Subscription",
    "SupervisorStrategy",
    "TLSSettings",
    "TapioError",
    "TapioSettings",
    "Terminated",
    "TimerScheduler",
    "WatchError",
    "__version__",
    "register_message",
    "remote_behavior",
    "spawner",
]
