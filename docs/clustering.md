# Clustering

Remoting lets two systems that already know about each other exchange
messages. Clustering answers the question remoting deliberately does not: who
is in this group right now.

```python
--8<-- "examples/tapio_examples/cluster_join.py"
```

Nothing here is a vote. Every node merges what it hears into what it believes,
the merge is written so that the order gossip arrives in cannot change the
result, and the leader is the first member in address order, which every node
works out for itself. There is no consensus algorithm in tapio and there is
not going to be one.

## What is in this release

Membership: joining, converging, leading, and leaving. Reachability: every
member is watched by a few others, and a member that stops answering is
reported unreachable by the nodes watching it. Downing: with a strategy
configured, the losing side of a partition is written off rather than blocking
the leader for ever, and the losing side downs itself. And the user-facing
surface an application reacts to membership through: cluster events delivered to
an actor's mailbox, roles, a cluster singleton with handoff, a group router
over the members of a role, and a receptionist that lists the providers of a
service on every member.

The surface is deliberately small. Clustering earns its keep only when an
application reacts to membership, and reacting is easiest when a change is just
another message: an event on a mailbox, handled by behaviour switching and
supervision like everything else, rather than a callback on some other thread.

## Statuses

A member moves up this ladder and never back down it.

| Status | Meaning | Set by |
|---|---|---|
| `joining` | contacted a seed, not yet accepted | the joining node |
| `up` | a full member | the leader, on convergence |
| `leaving` | a graceful exit was asked for | the leaving node |
| `exiting` | leaving, and every node has seen it | the leader, on convergence |
| `down` | declared dead, and may not return | the leader |
| `removed` | gone, and kept as a tombstone | the leader |

The order is the merge rule. When two nodes hold different views of one
member, the merged view takes the higher status, so a node that learns of a
`down` can never un-learn it however old the gossip that told it. It is also
why `Member.with_status` refuses to move a member backwards: a transition
that contradicted the lattice would be undone by the next gossip that arrived.

Akka has a `WeaklyUp` status between `joining` and `up`, which lets a node
join while another member is unreachable. tapio does not, deliberately. It
buys availability during a partition at the cost of a member that only half
the cluster has agreed on, and every feature that places something has to know
not to place it there. It is worth adding when somebody has the problem it
solves.

## Joining

Every node is given the same seed list, in the same order, its own address
included:

```python
--8<-- "tests/docs/test_clustering_page.py:join"
```

Every address in that list has to name a host and a port, and so does every
address that arrives in a cluster message. `tapio://orders` on its own parses,
since that is how a system with remoting switched off writes its own refs
down, but nobody can dial it, and a cluster reaches its members by dialling
them. A seed like that is refused where the list is passed, and one that
arrives on a socket is refused as a malformed frame.

A node asks every seed to let it in, and keeps asking until it sees itself in
the gossip that comes back, because a join is delivered at most once like
every other message in tapio. A node that is not a member itself ignores a
join request, which is what stops two nodes that started together from
admitting each other into two different clusters.

**Only the first seed in the list may form a new cluster**, and only after
`seed_form_after` in which it has heard from nobody at all. That rule is the
whole of the bootstrap safety. A restarted node hears the running cluster's
gossip in answer to its own join and joins that instead of founding a second
one, so `seed_form_after` has to stay comfortably longer than the time a
running seed takes to answer.

`join_seed_nodes` returns once this node is `up`. If it times out, the node is
still asking: the error is about how long you were prepared to wait, not about
the node giving up. A node that has left, or been downed, cannot join again as
itself, and `join_seed_nodes` raises `ClusterError` for it. Restart the system
to join as a new incarnation.

A node that crashes and restarts at the same address replaces the incarnation
that died. The seed that admits the new one downs the old one if it knows it.
If two seeds each admitted one of them, the running node downs the other when
it finds both in the gossip.

## Convergence, and the leader

A view has **converged** when every member that is not `down` or `removed` is
reachable and has seen that exact version of the gossip. Convergence is not
consensus. It is the condition under which the leader is allowed to act, and
that is all it is used for.

The leader is the first member in address order, among those no live member
reports unreachable, whose status is `up` or `leaving`. If there is none, for
example before anybody is `up` or while every `up` member is unreachable, it is
the first such member of any live status, `joining` and `exiting` included:
somebody has to be able to accept the first join. A leader acts only on a
converged view, so a fallback leader during a split does nothing until the
split is resolved. Every node computes the leader, one node acts on it, and
there is no handover protocol because there is no state to hand over.

A leader with an unreachable member converges on nothing and therefore does
nothing. Joins wait, leaves wait, and the cluster keeps running. That blocking
is what a [downing strategy][tapio.cluster.downing.DownStrategy] resolves;
without one configured, it is where the cluster stays until the member answers
again or an operator downs it.

## Leaving

```python
--8<-- "tests/docs/test_clustering_page.py:leave"
```

The member walks out rather than vanishing: `leaving`, then `exiting` once
every node has seen it, then `removed`. Each step needs a converged view, so
leaving takes as long as agreement takes, and every node ends up holding the
same tombstone. A [cluster singleton](#cluster-singletons) on the leaving member
lets go the moment it hears of its own leave, and no successor starts until the
member is removed. Wherever the leave was asked for, the two instances do not
normally overlap. An instance still busy in a handler when its host lets go can
overlap the successor until that handler returns.

The tombstone is kept rather than pruned. Dropping the record would let a peer
holding an older view put the member back, since merging two views unions the
members in them. Pruning needs a way to know that every node has seen the
removal, and it is not in this release.

Leaving does not terminate the system. Ending the process is the
application's decision.

Terminating does leave the cluster, though. A clustered system adds a task to
the `cluster-leave` [shutdown phase](lifecycle.md#work-at-each-step-of-a-shutdown),
so `terminate` walks the member out before any actor stops, and a singleton on
it hands over instead of being lost with the node. The leave races the
shutdown deadline like every other shutdown task. It is skipped, with a
warning, when a member cannot be heard and no downing strategy is configured:
the view cannot converge then, so a leave could not finish, and waiting would
spend the whole deadline for nothing. The other members see this node become
unreachable instead, the same as a crash.

A leave is asked for through [leave][tapio.cluster.cluster.Cluster.leave] on
the node itself, or through a node's
[management port](#managing-a-cluster). It is never accepted
from across a link. Any system that completes a remoting handshake can address
a node's cluster daemon, and a leave it could send would bypass the token or
certificate the management port asks for.

## What a node gossips

One node picks one other member per round and sends it everything it
believes. The receiver merges, and answers immediately if its own view turns
out to be newer, which is most of why convergence takes rounds rather than
seconds. Traffic is therefore linear in the number of nodes, not quadratic.

The state itself is small and every part of it merges the same way:

- **Members**, merged pairwise by the status lattice above.
- **Reachability**, one observation per pair of nodes, each carrying the
  observer's own version so that an unreachability can be retracted by the
  node that reported it.
- **A vector clock**, merged by taking the higher count per node, which is how
  two views are ordered against each other when one is simply newer.
- **A seen set**, which is what makes convergence observable.

## Reachability

Reachability is a separate axis from membership, and conflating the two is the
classic mistake. A member can be `up` and unreachable at the same time. The
first is a decision the cluster made about it, the second is an observation
one node made about it, and only the second can be wrong.

Every node sorts the member addresses, finds itself, and watches the few that
follow it, wrapping round at the end:

```python
--8<-- "tests/docs/test_clustering_page.py:monitored"
```

So every member is watched by exactly that many others, whether or not
anybody has reason to send it anything, and the probing costs one message per
watched member per round rather than one per pair. All-to-all monitoring is
quadratic, and it is what makes naive implementations fall over at a few dozen
nodes.

An unreachable member is watched but not counted. The ring reaches past it to
the next member, so a node always watches `monitored_peers` members it can
count on, plus every unreachable member between them.

A watcher sends a heartbeat every `heartbeat_interval`, the watched member
answers, and a member that has not answered for `unreachable_after` is
recorded unreachable **by that node**. Nothing about that is a decision by the
cluster. It is one node saying it cannot get through, it travels in gossip
like everything else, and the node that said it is the only one that can take
it back, which it does the moment an answer arrives again.

A heartbeat says where to send the answer, and a node answers only an address
it has a reason to believe: a member of the view it holds, or a peer it
already has a link to. A real watcher always has the second, because its
heartbeat came over that link, so a node that is ahead on membership is still
answered and does not look dead for the round or two it takes this one to
catch up. What the rule refuses is the invented address. Answering by dialling
whatever a message names would let any peer that has finished a handshake make
this node open a connection to any host and port, as often as it cared to ask.

A member is unreachable to the cluster when **any** node says so, and
reachable again only when every one of them has retracted. That is
deliberately pessimistic. One node's bad link is enough to block convergence,
which is visible and recoverable, whereas ignoring a minority report is how a
half-partitioned node stays a member forever.

The transport's verdict counts as evidence too. When remoting gives up on a
link it says so on the event stream, and a watcher takes that as its member
going unreachable, because it arrives sooner than a window that has not run
out yet. The two sources are retracted separately: an answer to a probe brings
back the first, and a link coming up again brings back the second. An answer
never retracts what the transport said, since a peer that remoting is refusing
to carry frames to cannot answer at all.

The transport's verdict is recorded only for a member on this node's ring.
For any other member it is remembered, and the member starts from it if the
ring moves onto it. Every record stays in the gossip for good, so recording
the transport for every member a node ever had a link to grew with the square
of the cluster after one partition, and at a few hundred nodes the gossip no
longer fitted in a frame.

The ring reaching past unreachable members is what a downing strategy's safety
rests on. A strategy is safe because the two sides of a partition feed it
mirror-image views: each side sees the whole of the other as unreachable and
names the same losing side without a message crossing the split. Take a node
on one side and the run of far-side members that follows it on the ring. None
of that run counts, so the node watches all of it, however long it is. Every
far-side member is therefore watched by the nearest node on this side before
it, and this side sees the whole of the far side as unreachable. A long run
is covered a step at a time, one window per step for a member nobody had a
link to, and a node does not decide until its whole side has seen the view.

A record names its observer by address, not by incarnation. A node that
restarts at the same address therefore finds its predecessor's claims in the
gossip, counting again now that its address is live. It takes back every
claim under its address that it did not make itself, because only the
observer can retract a claim and it is the observer at that address now.

The two views are mirror images only up to the membership changes that were in
flight when the split came. A member admitted moments before may be known on
one side only, and a member the leader has just removed may still be `exiting`
on the other. The counting strategies allow for that. A side counts itself
over the `up` and `leaving` members the leader has accepted, and counts the far
side over every live member, so a change that crossed to one side cannot make both sides the
winner. A split during a join or a leave can therefore down both sides, which
is the safe direction. A `down` made on one side only is the case no count
covers: an operator downing a member while the cluster is split can make the
two views disagree about who is left.

Where the split runs is read from who has seen the current view, not from the
claims alone. A member that has seen it hears this side, whatever anybody
claims about it. A member that has not is across the split once somebody on
this side claims it, and the far side has to stay the same for `down_after`
before a node decides. The claims alone are not enough, because one that
crossed just before the cut stays in the view of the other side, where nobody
can take it back.

So a single broken link downs nobody. If two members lose each other and both
still hear the rest, every member goes on seeing the view through the others.
Convergence stays blocked until the link heals or an operator downs one of the
two. For this to hold, news of who has seen the view has to cross the cluster
well inside `down_after`, so keep `down_after` at several times
`gossip_interval`.

A strategy that raises is logged and asked again on the next turn, and
[LeaseMajority][tapio.cluster.downing.LeaseMajority] counts a lease that does
not answer within its `acquire_timeout`, or that fails, as lost.

A link coming up is not an answer either. It proves a process is accepting
connections, and what this node is asking is whether the daemon behind it is
still replying, so the next probe settles that one round later. Reading a
handshake as a reply would let a peer whose links churn faster than
`unreachable_after` look healthy forever without ever answering, which is the
failure the watching exists to catch.

Silence is judged behind an interface. The default is a fixed window, which has
no opinion about how variable a network is, so `unreachable_after` has to sit
well above `heartbeat_interval` or a slow moment reads as a dead node. Setting
`phi_accrual` switches to a phi-accrual detector, which learns the spread of a
peer's timings instead of being told a number and suspects it on a scale that
means the same confidence whether the link is fast and steady or slow and
jittery. It reads the same interface, so nothing else about the monitor
changes, and `phi_threshold` and `phi_acceptable_pause` tune it.

The detector does not learn from an outage. A silence long enough to call the
member unreachable is left out of its timings, so the next failure is noticed
as fast as the first. The other side of this is that a member that becomes
slower for good, by more than the detector tolerates, stays suspect. Raise
`phi_acceptable_pause` if that slowness is acceptable.

### One rule this contradicts

Remoting says [recovery from a quarantine is never
automatic](unreachable.md#recovery-is-explicit): a system that gave up on a
peer stays given up on until somebody calls `reconnect`. A
clustered system does not follow that rule for its own members. Each round, a
node clears the quarantine on every alive member, so nothing it might have to
talk to is left refused.

The rule is right for a single system and wrong here, and the difference is
membership. One node alone cannot tell a false alarm from a dead peer, so it
refuses to guess twice. A cluster does not have to guess: an unreachable
member has not been downed, so it is still a member, and the cluster's job is
to keep trying to reach it until a downing strategy says to stop. Only
members are forgiven, and only while nobody has decided otherwise: a peer this
system talks to but has not clustered with follows remoting's rule as before.

It covers every member and not only the ones this node watches, because the
two sets are different jobs. The ring decides who is *judged*, and it is a few
nodes per member so that heartbeat traffic stays linear. Gossip goes to any
member at all. A node therefore has to be able to dial members it does not
watch, and if only the watching node forgave a quarantine then every other
pair would stay refused for good. In a cluster larger than `monitored_peers`
that is most pairs, and a partition that healed would never converge again.

Clearing a quarantine dials nothing. It says only that this node is willing to
be associated again, so doing it every round for a member that is perfectly
reachable costs a set lookup and changes nothing.

## Cluster events

Membership changes reach an application as messages, delivered to an ordinary
actor's mailbox. An actor subscribes, and from then on it is told what changed:

```python
--8<-- "tests/docs/test_clustering_page.py:subscribe"
```

There are seven events, all carrying the member they are about:
[MemberUp][tapio.cluster.events.MemberUp],
[MemberLeaving][tapio.cluster.events.MemberLeaving],
[MemberRemoved][tapio.cluster.events.MemberRemoved],
[UnreachableMember][tapio.cluster.events.UnreachableMember],
[ReachableMember][tapio.cluster.events.ReachableMember],
[LeaderChanged][tapio.cluster.events.LeaderChanged], and
[SelfDown][tapio.cluster.events.SelfDown]. Subscribing to none of them in
particular means all of them. The subscriber has to accept the events it asks
for as part of its declared message type, because they arrive on its own
mailbox and are type-checked like anything else. A subscriber that cannot take
an event it asked for is dropped, with a warning in the log. An actor that
does not want the events in its own type can subscribe an adapter from
[message_adapter][tapio.actor.context.ActorContext.message_adapter] instead.

A removal is reported once for each incarnation. A node that crashes and
restarts at the same address is a new member with a new `uid`, and
`MemberRemoved` for the old one carries the old `uid`. A subscriber that keeps
one member per address compares the `uid` before it drops one.

A subscriber hears the current membership the moment it subscribes, as the
events that would have carried it: an actor that starts after the cluster has
formed is told who is up before it is told what changes next. So there is no
separate "give me a snapshot" call, and no window in which a late subscriber has
missed something it can never learn.

An event is this node's view, not the truth. It is emitted when this node's own
membership state moves, so two nodes may see the same change a gossip round
apart. That is the same guarantee everything else in clustering gives.

A subscriber that stops is forgotten, because the daemon watches it. For an
adapter, the daemon watches the actor that owns it. A ref with nothing to
watch, such as a dead-letter ref, is refused with a warning. So is a ref to an
actor on another node: events are not registered on the wire, so a subscriber
must be a local actor, and each node tells its own subscribers. Call
[unsubscribe][tapio.cluster.cluster.Cluster.unsubscribe] only for an actor that
wants to keep running and stop listening.

## Roles

A role is what a node says it is for, fixed when it joins and part of what the
cluster agreed on when it accepted the node:

```python
--8<-- "tests/docs/test_clustering_page.py:roles"
```

Every member carries its roles in the gossip, so every node can filter on them
without asking anyone. The two features below are the filtering: a singleton
runs on the oldest member of a role, and a group router spreads work over the
members of one.

## Cluster singletons

Some work has to happen in exactly one place: a scheduler that must not fire
twice, a coordinator that owns a piece of state. A
[ClusterSingleton][tapio.cluster.singleton.ClusterSingleton] places one such
actor and moves it when its host goes away.

```python
--8<-- "examples/tapio_examples/cluster_singleton.py"
```

Spawn the same manager on every node. Each watches membership, and the manager
on the oldest member of the singleton's role, and only that one, runs the
instance. "Oldest" is the member with the lowest `up_number`, the order the
leader accepted members in, which every node computes the same way from the same
gossip. So at a converged view exactly one manager runs the instance, with no
election and no lock.

Handoff is triggered by a host going away, and a successor starts only once the
old host is removed. A crash is only ever seen as removal: every manager hears
`MemberRemoved`, recomputes the oldest, and the new oldest starts the instance.

A graceful leave is seen earlier, as `MemberLeaving`. The leaving host lets its
instance go when it hears that about itself. Every other manager goes on
counting the leaving host as the oldest, so no successor starts before the
removal. The removal needs every member, the leaving host included, to have seen
the leave, so by then the host has asked its instance to stop. That holds
wherever the leave was asked for: on the host, or with `tapio-cluster leave`
pointed at any other node. The host does not wait for its instance to finish
stopping, though. An instance still busy in a handler when the successor starts
overlaps it until that handler returns.

A host on the losing side of a split is downed rather than removed, and it never
sees its own removal. Its manager lets the instance go on `SelfDown` and never
hosts again. The majority starts a successor once it has removed the old host,
which can be before the downed side has noticed, so two instances can overlap
for up to the difference between the two sides' `down_after`. Set
`terminate_on_down` or act on `when_downed` to end the downed process as well.

A host starts the instance once. If the instance fails with no supervision, or
returns `Behaviors.stopped()`, it is not started again, and the singleton runs
nowhere until another node takes over. A warning in the log says so. Supervise
the instance with `SupervisorStrategy.restart()`, and do not have it stop itself
if you want to keep it.

The instance is a fresh start wherever it runs, not a move of live state. What
mattered on the old host does not cross to the new one, which is the honest
shape of a thing that has to survive its host going away. If it owns state that
has to outlive a node, that state belongs somewhere the next host can read it,
not in the actor's memory.

A singleton comes with no proxy to send through. To reach the instance from any
node, have it register itself with the [receptionist](receptionist.md) when it
starts, and subscribe to its key where you need it. When the instance moves, the
listing follows it. A [group router](#group-routers) does not work for this. It
sends to every member of the role in turn, and only one of them hosts the
instance, so the rest of the messages become dead letters.

## Group routers

A [pool router](supervision.md) owns its routees, spawning them as its own
children. A group router owns none of them. It routes to whatever actor each
member of a role publishes at an agreed path, and the pool follows membership:

```python
--8<-- "tests/docs/test_clustering_page.py:group-router"
```

A member that joins is added, and one that is removed or goes unreachable is
dropped within a convergence. An empty group is not the end of the router, the
way an empty pool is: members come and go, so instead of stopping it holds and
dead-letters what it is handed until a routee appears.

A message the chosen routee cannot be sent becomes a dead letter too, and the
router carries on. That is the case for a type without `@register_message`, or
a message over the frame limit, when the routee is on another node. The sender
gets no error, because its own `tell` was to the router. A routee on the
router's own node takes the same message, so a test on one node does not show
the problem.

The routee on each node is reached by its bare path, the way the cluster daemon
itself is, so it has to be published as a well-known name there with
`system.refs.register_well_known(ref)`. That is the one piece of setup a group
router needs beyond a pool, and it is what lets a router on any node address the
routee without knowing which incarnation is answering over there. Selection
reuses the same [RoutingStrategy][tapio.actor.router.RoutingStrategy] as a pool,
so round-robin and anything written for a pool works here without a change.

The message type is named rather than read off a routee, because the routees are
on other nodes and there is no spawned child here to read it from. That is the
only difference in how the two routers are built.

## Finding actors across the cluster

The [receptionist](receptionist.md) works the same on a clustered system as on a
single one, and its listing covers every member. A provider registered on one
node is listed on all of them. A member that is removed or becomes unreachable
has its providers dropped, the same rule a group router follows.

A group router reaches one actor per member, at a path published as a
well-known name. The receptionist lists any number of actors per member, typed
by their key, and needs no well-known name from the application. Use a group
router to spread work over one actor per node, and the receptionist to find
actors that come and go.

## Managing a cluster

Reading a cluster's membership and downing a stuck member are things an
operator does from outside the application, so they happen over a small HTTP
port a node opens rather than through a code path the application has to carry.
A node given [ManagementSettings][tapio.settings.ManagementSettings] answers a
few requests: one reads what it believes, and the others ask it to let a member
leave or to down one.

```python
--8<-- "examples/tapio_examples/cluster_management.py"
```

The `tapio-cluster` command is the client, and the same requests are a `curl`
away for anyone who would rather script them. It ships in the `cli` extra
rather than in the library, so a service that embeds tapio does not carry the
command's own dependencies to run the runtime:

```bash
uv add 'tapio-py[cli]'

tapio-cluster --port 25530 status
tapio-cluster --port 25530 leave tapio://orders@10.0.0.2:2551
tapio-cluster --port 25530 down  tapio://orders@10.0.0.3:2551
```

An operator reaches the cluster through any one node, since every node holds
the whole view. What a `status` reports is that node's view, which is the truth
once the cluster has converged and its best guess until then, the same caveat
every gossip-based answer carries. A `leave` or a `down` is answered the moment
the node has been asked, not once the member has gone: the decision travels as
gossip like every other one, so the node replies `202 Accepted` and the next
`status` shows it taking effect.

A node that has been removed from the cluster can keep running, and its port
with it. It cannot act on the cluster any more, so it answers a `leave` or a
`down` with `409 Conflict`: ask another node. Its `status` still answers, with
the view it had when it was removed.

A script can rely on the exit code of the command:

| Exit code | Meaning |
|---|---|
| 0 | the node did what was asked |
| 1 | the node refused, and the error says why |
| 2 | no node answered: a wrong option, a port nobody listens on, or a server that is not a tapio management port |

Downing over this port is the operator's version of the move a
[downing strategy][tapio.cluster.downing.DownStrategy] makes on its own. It is
for a member no strategy will reach: one that is unreachable to everyone, so no
split fires a
strategy, or a cluster running with no strategy configured at all. The member
goes to `down` exactly as a strategy would put it there, and a `down` cannot be
taken back. The downed member hears the decision as gossip, and
[when_downed][tapio.cluster.cluster.Cluster.when_downed] returns on it. It shuts
itself down if it was clustered with `terminate_on_down`, which works with no
strategy configured. In a small cluster the downed member often hears of its
downing only after the leader has removed it, since nobody gossips to a downed
member. That counts as being downed too.

The port can down a member, so it is a serious surface, and it is off unless it
is configured, like remoting. When it is on it binds loopback by default.
Binding it anywhere another host can reach requires a token, the same refusal
remoting makes about a secret:

```python
--8<-- "tests/docs/test_clustering_page.py:management-token"
```

The token is presented as `Authorization: Bearer <token>` and compared in
constant time. On loopback it is optional, since reaching the port at all
already means being on the machine.

This port is not an API to put a crowd in front of. It expects loopback or a
sidecar. It holds at most thirty-two connections at once and refuses the rest
with a `503`. The cap is there because this port answers on the same event loop
the cluster daemon replies to heartbeats on. A flood that starves that loop
stops the node answering probes, and the rest of the cluster then calls it
unreachable. A cluster with a downing strategy removes such a node. See
[the security page](security.md) for what the port expects of a deployment.

The port also speaks TLS, using the same
[TLSSettings][tapio.settings.TLSSettings] remoting does:

```python
--8<-- "tests/docs/test_clustering_page.py:management-tls"
```

With `certfile` and `keyfile` the port answers HTTPS, and the command reaches
it with `--tls` (or a `--cafile` that trusts the server's certificate). Add
`cafile` on the node and the port also requires a client certificate signed by
that authority, which authenticates the operator the way a token does. Mutual
TLS is therefore the second way to satisfy the bind-beyond-loopback rule: a
bearer token alone travels in a header, so a plaintext bind beyond loopback
leaks it, while a token over TLS or a client certificate does not. The command
presents its certificate with `--client-cert` and `--client-key`. It refuses
`--client-key` without `--client-cert`, since a key alone does not turn TLS on.

The certificate and key are loaded while the cluster is being constructed. A
file that is missing or cannot be read makes `Cluster(...)` raise `OSError` and
release the port, rather than leave a port bound that never answers. Over TLS,
a connection refused by the cap is closed without a `503`, so the command
reports that it could not reach the node.

## Addressing, and the one uid rule this bends

A cluster daemon publishes itself as a well-known name at `/system/cluster`,
so it can be addressed by a bare path with no incarnation uid. That is the
opposite of [the rule refs normally follow](remoting.md), and it is opt-in for
exactly one reason: a seed is named by an address in a configuration file, and
a joining node has no way to know which incarnation is answering over there.
A clustered system's receptionist is published at `/system/receptionist` for
the same reason: gossip tells a member another member's address and no uid of
any actor on it. Every other ref still carries its uid and still addresses one
incarnation only.
