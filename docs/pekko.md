# Coming from Pekko

tapio is inspired by Apache Pekko's typed actor API. This page is for a reader
who knows Akka or Pekko and is evaluating tapio. The first part maps Pekko's
concepts to tapio's, including the ones tapio does not provide. The second part
lists the differences that are deliberate, each with its reason.

The page is a reference. It is not a promise to follow Pekko's API. Where a
Pekko name and a tapio name differ, the tapio name is the one that stays.

The Pekko names below are from the typed API, because tapio has no classic
actors. Where a concept exists only in classic Pekko, the row says so.

## Actors

| Pekko | tapio |
|---|---|
| `ActorSystem(guardian, name)` | [ActorSystem][tapio.actor.system.ActorSystem], created inside a coroutine and given no guardian behavior. `system.spawn(behavior, name)` starts a top-level actor under `/user` |
| `ActorRef[T]`, `tell` and `!` | [ActorRef][tapio.actor.ref.ActorRef] and `ref.tell(message)` |
| none | `await ref.offer(message)`, which waits for room in a bounded mailbox |
| `ActorContext[T]` | [ActorContext][tapio.actor.context.ActorContext] |
| `context.self` | `ctx.self_ref` |
| `context.spawn`, `context.spawnAnonymous` | `ctx.spawn`, `ctx.spawn_anonymous` ([Starting](lifecycle.md#starting)) |
| `context.stop(child)` | not provided. Send the child a message its behavior answers with `Behaviors.stopped()` |
| `context.watch`, `context.unwatch` | `ctx.watch`, `ctx.unwatch` ([Watching](lifecycle.md#watching)) |
| `context.watchWith` | not provided. The watcher receives [Terminated][tapio.actor.signals.Terminated] |
| `context.log` | `ctx.log`, which tags every record with the actor's path |
| `context.messageAdapter` | [message_adapter][tapio.actor.context.ActorContext.message_adapter] |
| `context.ask`, `context.pipeToSelf` | not provided. A handler is a coroutine and can await the result itself |
| `Behaviors.setup`, `receive`, `receiveMessage` | `Behaviors.setup`, `Behaviors.receive`, `Behaviors.receive_message` on [Behaviors][tapio.actor.behavior.Behaviors] |
| `Behaviors.receiveSignal` | the `on_signal=` argument of `Behaviors.receive` and `Behaviors.receive_message` |
| `Behaviors.same`, `stopped`, `empty`, `ignore`, `unhandled` | the same five, as `Behaviors.same()` and so on |
| `AbstractBehavior` | [AbstractBehavior][tapio.actor.behavior.AbstractBehavior] |
| `Behaviors.withTimers`, `TimerScheduler` | `Behaviors.with_timers`, [TimerScheduler][tapio.actor.timers.TimerScheduler] |
| `Behaviors.withStash`, `StashBuffer` | `Behaviors.with_stash`, [StashBuffer][tapio.actor.stash.StashBuffer] |
| `Behaviors.intercept`, `monitor`, `withMdc`, `logMessages` | not provided |
| `PostStop`, `PreRestart`, `Terminated`, `ChildFailed` | [PostStop][tapio.actor.signals.PostStop], [PreRestart][tapio.actor.signals.PreRestart], [Terminated][tapio.actor.signals.Terminated], [ChildFailed][tapio.actor.signals.ChildFailed] ([Signals](lifecycle.md#signals)) |
| `ask` and `?` | `await ref.ask(make, expect=...)` ([Asking for an answer](getting-started.md#asking-for-an-answer)) |
| `StatusReply` | not provided. Put the refusal in the reply type ([Failure is not the same as refusal](supervision.md#failure-is-not-the-same-as-refusal)) |
| `MailboxSelector.bounded` | [MailboxConfig][tapio.actor.mailbox.MailboxConfig] with a `capacity` and an [OverflowStrategy][tapio.actor.mailbox.OverflowStrategy] |
| Dead letters | `system.dead_letters.subscribe(handler)` ([Where messages go when nobody takes them](lifecycle.md#where-messages-go-when-nobody-takes-them)) |
| `EventStream` | [EventStream][tapio.actor.events.EventStream] at `system.events`, which calls a function rather than sending to an actor |
| `Routers.pool` | [Routers.pool][tapio.actor.router.Routers.pool] ([One address, several actors](getting-started.md#one-address-several-actors)) |
| `Routers.group(serviceKey)` | [Routers.group][tapio.actor.router.Routers.group], which routes over the members of a cluster role rather than over a service key |
| `Receptionist`, `ServiceKey` | [Receptionist][tapio.actor.receptionist.Receptionist], [ServiceKey][tapio.actor.receptionist.ServiceKey] ([Finding actors](receptionist.md)) |
| `CoordinatedShutdown` | `system.on_shutdown(phase, name, task)`, with five phases ([Work at each step of a shutdown](lifecycle.md#work-at-each-step-of-a-shutdown)) |
| Dispatchers, and a dispatcher for blocking calls | one event loop per system, and `ctx.run_blocking` on a bounded thread pool ([Blocking calls](blocking.md)) |
| Configuration in HOCON | [TapioSettings][tapio.settings.TapioSettings], Pydantic settings that read `TAPIO_` environment variables |
| Classic actors: `Actor`, `Props`, `ActorSelection` | not provided |

## Supervision

| Pekko | tapio |
|---|---|
| `Behaviors.supervise(b).onFailure[E](strategy)` | `Behaviors.supervise(b).on_failure(strategy, on=E)` ([Supervision](supervision.md)) |
| `SupervisorStrategy.resume`, `restart`, `stop` | [SupervisorStrategy][tapio.actor.supervision.SupervisorStrategy]`.resume()`, `.restart()`, `.stop()` |
| `restart.withLimit(maxNrOfRetries, withinTimeRange)` | `SupervisorStrategy.restart(max_restarts=..., window=...)` |
| `SupervisorStrategy.restartWithBackoff` | `SupervisorStrategy.restart(backoff=Backoff(...))` ([Backoff](supervision.md#backoff)) |
| `Escalate`, in classic Pekko | `SupervisorStrategy.escalate()` ([Escalation](supervision.md#escalation)) |

## Remoting

| Pekko | tapio |
|---|---|
| Artery | [RemoteSettings][tapio.settings.RemoteSettings] and a TCP link ([Remoting](remoting.md)) |
| Artery TLS | [TLSSettings][tapio.settings.TLSSettings] |
| Serialization bindings | `@register_message()` and a JSON codec ([What actually goes over the wire](remoting.md#what-actually-goes-over-the-wire)) |
| `ActorRefResolver` | `await system.resolve(uri, expect=...)` and `await ctx.resolve(uri, expect=...)` |
| Remote death watch | `ctx.watch` on a ref to another node ([When a node stops answering](unreachable.md)) |
| Quarantine | quarantine, lifted with `system.remote.clear_quarantine` and `system.remote.reconnect` ([Recovery is explicit](unreachable.md#recovery-is-explicit)) |
| Remote deployment, in classic Pekko | `spawner(offers=[...])` and `@remote_behavior()` ([Starting an actor on another node](remoting.md#starting-an-actor-on-another-node)) |

## Cluster

| Pekko | tapio |
|---|---|
| `Cluster(system)`, seed nodes, `Join` | [Cluster][tapio.cluster.cluster.Cluster] and `join_seed_nodes` ([Joining](clustering.md#joining)) |
| `Leave` | [leave][tapio.cluster.cluster.Cluster.leave] ([Leaving](clustering.md#leaving)) |
| Member statuses | [MemberStatus][tapio.cluster.member.MemberStatus]: `joining`, `up`, `leaving`, `exiting`, `down`, `removed`, with no `WeaklyUp` ([Statuses](clustering.md#statuses)) |
| `Subscribe` to cluster events | [subscribe][tapio.cluster.cluster.Cluster.subscribe] and seven events ([Cluster events](clustering.md#cluster-events)) |
| Roles | `roles` on [ClusterSettings][tapio.settings.ClusterSettings] ([Roles](clustering.md#roles)) |
| Phi accrual failure detector | `phi_accrual` on [ClusterSettings][tapio.settings.ClusterSettings], off by default ([Reachability](clustering.md#reachability)) |
| Split Brain Resolver | the `downing=` argument of `Cluster`, with [KeepMajority][tapio.cluster.downing.KeepMajority], [StaticQuorum][tapio.cluster.downing.StaticQuorum], [KeepOldest][tapio.cluster.downing.KeepOldest], [DownAll][tapio.cluster.downing.DownAll] or [LeaseMajority][tapio.cluster.downing.LeaseMajority] |
| `Lease` | [Lease][tapio.cluster.downing.Lease], used only by `LeaseMajority` |
| `ClusterSingleton` | [ClusterSingleton][tapio.cluster.singleton.ClusterSingleton] ([Cluster singletons](clustering.md#cluster-singletons)) |
| The singleton proxy | not provided. The instance can register itself with the receptionist, and callers find it there |
| Group router over the cluster | `Routers.group(...)` ([Group routers](clustering.md#group-routers)) |
| Cluster receptionist | the same receptionist, whose listings cover every member on a clustered system ([In a cluster](receptionist.md#in-a-cluster)) |
| Pekko Management, cluster HTTP management | [ManagementSettings][tapio.settings.ManagementSettings] and the `tapio-cluster` command ([Managing a cluster](clustering.md#managing-a-cluster)) |
| Cluster Bootstrap, Pekko Discovery | not provided. Nodes join from a seed list deployed with them |

## Testing

| Pekko | tapio |
|---|---|
| `ActorTestKit` | the pytest fixtures `tapio.testkit` registers, such as `actor_system` and `make_probe` ([Fixtures, with nothing to import](testing.md#fixtures-with-nothing-to-import)) |
| `TestProbe` | [TestProbe][tapio.testkit.probe.TestProbe] |
| `BehaviorTestKit` | [BehaviorTestKit][tapio.testkit.behavior.BehaviorTestKit] |
| `ManualTime` | [ManualTime][tapio.testkit.manual_time.ManualTime] ([Time that the test controls](testing.md#time-that-the-test-controls)) |
| `LoggingTestKit` | not provided |
| Multi-node testing | `two_nodes()` and its link faults ([Two nodes, and a network that can be broken](testing.md#two-nodes-and-a-network-that-can-be-broken)) |

## Modules tapio does not provide

| Pekko | tapio |
|---|---|
| Cluster Sharding | not provided, and out of scope permanently |
| Distributed Data | not provided, and out of scope permanently |
| Persistence: event sourcing and durable state | not provided |
| Reliable delivery: `ProducerController` and `ConsumerController` | not provided. Delivery is at-most-once, as described below, and [Reliable delivery](reliable-delivery.md) shows how to build on it |
| Distributed Publish Subscribe | not provided |
| Streams, Connectors, HTTP, gRPC, Projections | not provided |

## The intentional differences

**A handler is a coroutine.** It is an `async def` that returns the next
behavior, and it can await. While it awaits, the actor reads no other message.
A Pekko handler is synchronous, and a future's result comes back as a message
through `pipeToSelf`. In Python, I/O happens by awaiting, so an actor that could
not await would need that indirection for every call it makes. The cost is that
an awaited `ask` holds the actor's mailbox until the reply arrives.

**A system runs on the event loop it was created on.** `ActorSystem(...)` is
called inside a coroutine, and every actor's task is created on that loop. The
system has no guardian behavior of its own. An application spawns its
top-level actors with `system.spawn`, and `async with ActorSystem(...)` shuts the
tree down at the end of the block. This is what asyncio-native means here: the
system is a set of tasks, and it needs a running loop to put them on.

**Messages are validated Pydantic models.** Every message subclasses
[Message][tapio.message.Message], a frozen Pydantic model. `tell` checks the
message against the recipient's declared type, and the message is validated
again on delivery unless `validate_on_tell` is off. Pekko gets the same check
from the Scala or Java compiler. Python has no compiler that enforces it, so
tapio checks at runtime. The README measures what that costs per message.

**A full bounded mailbox fails the send by default.** Once a mailbox has a
capacity, its default overflow strategy is `FAIL`: `tell` raises
`MailboxFullError` in the sender and nothing is discarded. A Pekko bounded
mailbox sends the message that does not fit to dead letters. tapio raises
because the sender is the one that can choose what to do next: slow down, drop
the message, or send it somewhere else. `DROP_NEW` gives the Pekko behavior, and
`await ref.offer(message)` waits for room instead. A `FAIL` send from another
thread has nobody to raise into, so it becomes a dead letter.

**An ask names its reply type, and fails as soon as the target is gone.** The
`expect=` argument is required, and a reply of another type raises
`AskTypeError`. A promise has no declared type of its own, so without `expect`
the reply would be the one delivery in the library that nothing checks. The ask
also watches its target. A target that stops raises `AskTargetTerminated` at
once, and a peer that is unreachable raises `AskTargetUnreachable`. A Pekko ask
completes with the reply or with a timeout. tapio does not wait out the timeout,
because the caller can act sooner on knowing that the target is gone.

**Supervision can escalate, and the default is to stop.** A failure that no rule
matches stops the actor, as in Pekko's typed API. tapio also has `escalate()`,
which fails the parent and hands the decision to the parent's own supervisor.
It exists for a child whose failure means the parent's state is wrong too. An
escalation that reaches the top of the tree terminates the system, and
`when_terminated()` raises the cause.

**Supervision never crosses a link.** There is no supervised child on another
node. A spawner on the other node starts the actor as its own child and
supervises it there. The requester holds a ref and watches it. If a parent
supervised a child on another node, every restart decision would be a frame on
a link that can go silent halfway through the decision.

**Delivery across a link is at-most-once, death watch included.** There are no
acks and no resends, for application messages and for the frames that carry
death watch. Pekko's Artery resends its system messages until the peer
acknowledges them. A tapio frame that is lost is not sent again. A watch request
that cannot reach the peer is answered on this side with `Terminated`, as if the
peer had gone. A termination notice that cannot reach the peer ends the
association, which tells every watcher on the peer. So no watcher is left
waiting for a signal that will never arrive. A resend buffer would make delivery
at-least-once, and every receiver would then have to tolerate repeats. Only the
application knows which of its messages are safe to repeat, so an upgrade
belongs in its protocol, with an idempotency key or a sequence number.
[Reliable delivery](reliable-delivery.md) shows how.

**A quarantine is lifted by hand.** A peer that has been silent for
`unreachable_after` is quarantined: its watchers are told `Terminated`, a
`PeerUnreachable` event is published, and sends to it become dead letters.
Pekko quarantines one incarnation of a peer for good, so the way back is a
restart of that peer. tapio quarantines an address, and `clear_quarantine` and
`reconnect` let the same incarnation back in. Nothing does that on its own. The
watchers were told that live actors had stopped, so a link that came back
quietly would leave two nodes with contradictory beliefs and no moment at which
either could notice. A clustered system is the exception: it lifts the
quarantine on its own members, because the membership tells it they are still
members. [One rule this contradicts](clustering.md#one-rule-this-contradicts)
explains it.

**The handshake pins the protocol version, not the package version.** Both ends
must agree on `PROTOCOL_VERSION`, which describes the wire format. The tapio
version travels in the handshake for diagnostics and is never compared. So a
release that does not change the wire format does not stop two nodes from
talking, and a fleet can be upgraded one node at a time.

**A type key on a frame is a registry key, never a class name to import.**
`@register_message()` gives a message class the key its frames carry. The
receiving node looks the key up in its registry, and a key that is not there
becomes a dead letter naming the key. Nothing is imported to find out what the
key might mean, because importing a name that arrived on a socket is remote code
execution.

**Listening beyond loopback needs a shared secret.** Remoting is off unless it is
configured. When it is, the port is bound while the system is being constructed,
and a `bind_host` other than loopback with no `secret` raises
`InsecureRemoteConfig` at that point. A configuration that would serve strangers
therefore fails to start. The [security page](security.md) says what the
transport is and is not designed for.

**There is no `WeaklyUp` status.** In Pekko, `WeaklyUp` lets a node join while
another member is unreachable. It buys availability during a partition at the
cost of a member that only part of the cluster has agreed on, and every feature
that places an actor would then have to avoid that member. The status can be
added when somebody has the problem it solves.

**The cluster receptionist does not use distributed data.** Each node is the
only writer of its own registrations. It sends the whole set to every other
member when the set changes, and again at a fixed interval in case a send was
lost. A node replaces what it holds for a member with each newer set, so there
is nothing to merge, and the receptionist needs no replicated data type.

**Shutdown races one deadline.** The phases and the stopping of the tree share
`shutdown_timeout`. Pekko's `CoordinatedShutdown` gives each phase its own
timeout. With one deadline, the worst case follows `shutdown_timeout`, plus a
few seconds for cleanup, and does not grow with the depth of the tree.

**Sharding and distributed data are out of scope permanently.** Placing an
entity on one node, moving it when that node goes away, and replicating state so
that two nodes can write it are much larger problems than agreeing on who is in
the cluster. Both need agreement of a kind tapio does not attempt, since it
ships no consensus algorithm. An application that needs either should use a
system built for it, such as Ray, or put a broker between its nodes.
