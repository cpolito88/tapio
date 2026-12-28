# The life of an actor

An actor is three things that always travel together: a **path**, a
**mailbox**, and a **behavior**. The path is where it sits in the tree, the
mailbox is what it has been sent, and the behavior is what it does with the
next message. Everything on this page follows from those three.

## Starting

`system.spawn(behavior, name)` starts a top-level actor, and `ctx.spawn` from
inside a behavior starts a child. Both return a ref, immediately: the actor
starts on its own, nobody waits for it, and a message sent to it in the next
line arrives after it has started.

```python
--8<-- "examples/tapio_examples/hello_world.py"
```

Names are unique among siblings, and reusing one raises `ActorNameError`
rather than silently addressing the wrong actor. Where a name does not matter,
`spawn_anonymous` generates one beginning with `$`. That prefix is reserved for
generated names, so `spawn` refuses a name that starts with it.

Every ref carries an incarnation **uid** as well as a path. A ref to an actor
that has stopped does not become a ref to the next actor at that path, which
is what stops a stale reference from quietly addressing a stranger. The uid is
random, so this holds across a restart of the whole system too.

## Holding state

State lives in a closure over `Behaviors.setup`, or in the fields of an
`AbstractBehavior`. Both are ordinary Python variables, and neither needs a
lock, because one actor handles one message at a time and nothing else in the
process can be inside its handler.

```python
--8<-- "examples/tapio_examples/counter.py"
```

That is the property to keep in mind when deciding what should be an actor:
anything that would otherwise need a mutex is a candidate.

## Changing what happens next

A handler returns the behavior for the next message. `Behaviors.same()` keeps
the current one, and returning a different behavior switches to it, which is
how a protocol with states is written without a state variable and a chain of
`if`s:

```python
--8<-- "examples/tapio_examples/state_machine.py"
```

`Behaviors.stopped()` ends the actor. That is the way to stop one: send a
message its behavior answers with `stopped()`, rather than reaching for the
runtime.

## Signals

Alongside messages, an actor is told about its own lifecycle on the system
lane, which is drained ahead of ordinary traffic:

| Signal | When |
|---|---|
| `PostStop` | after the last message, unless the shutdown deadline passes first |
| `PreRestart` | before a restart replaces the behavior |
| `Terminated` | an actor this one watched has stopped |

`PostStop` is where a resource an actor opened is closed when the actor stops.
It runs whether the actor returned `stopped()`, a supervisor decided `stop`,
or the system shut down in time.

An actor that is still in a handler when `shutdown_timeout` runs out is
cancelled, and its `PostStop` does not run. A resource that has to be closed
even then is closed in a [shutdown task](#stopping-the-tree) of the
`close-resources` phase, or in a `finally` in the handler that uses it.

A restart is not a stop. The failing incarnation gets `PreRestart` instead,
and `PostStop` does not follow, even when a stop arrives while the restart is
backing off. So an actor that holds a resource closes it in both handlers, or
keeps it outside the part of the actor that a restart runs again.

A restart stops the failed incarnation's children, and the new incarnation is
not told about it. It never watched them, so no `Terminated` for them reaches
it, not even one that was already queued when the restart began. Its own
`setup` spawns and watches their replacements.

There is a fourth signal, `ChildFailed`. A child's escalated failure travels
as one, but supervision handles it, so a signal handler never sees it.

## Watching

Watching is how one actor finds out that another has stopped, without asking
and without polling. A liveness check is out of date as soon as you have the
answer; `Terminated` is not, because it is delivered by the thing that stopped.

```python
--8<-- "examples/tapio_examples/death_watch.py"
```

The pattern that page is really about is eviction. A map of live actors stays
true because the map's owner watches what it holds, so an entry is removed by
the actor stopping rather than by whoever remembered to clean up.

## Stopping the tree

`await system.terminate()` drains the tree from the leaves up: a parent is not
stopped before its children, so a child can still send to its parent while it
shuts down. `async with ActorSystem(...)` does the same thing at the end of
the block.

```python
--8<-- "examples/tapio_examples/graceful_shutdown.py"
```

Shutdown races **one deadline for the whole tree**, not one per actor, so the
worst case tracks `shutdown_timeout` rather than multiplying by depth. An
actor still inside a handler when the deadline passes is cancelled, and the
warning names its path so the slow one is identifiable rather than anonymous.

Cancelling a handler runs its `finally` blocks, and those can await. Shutdown
gives that cleanup one second past the deadline, shared by the whole tree. An
actor still running after that second is abandoned: it stays cancelled, but
`terminate` returns without it, and a second warning says so. With no
shutdown tasks added, the worst case is therefore `shutdown_timeout` plus one
second, however the handlers clean up.

After shutdown starts, `spawn` raises `ActorSystemTerminating`. A `tell` still
reaches an actor that has not stopped yet, and becomes a dead letter once it
has. Neither is silent, and neither leaks a task.

## Work at each step of a shutdown

Some work on the way down belongs to no single actor: closing a listening
socket, waiting for the requests already taken, closing a connection every
actor shared. `system.on_shutdown(phase, name, task)` adds an async function to
one of five named phases, and `terminate` runs them in this order:

| Phase | When | Typical work |
|---|---|---|
| `service-unbind` | first, every actor still running | stop accepting new work |
| `service-requests-done` | after that | wait for the work already accepted |
| `cluster-leave` | after that | leave the cluster gracefully (the cluster adds this itself) |
| `before-actors-stop` | last before the tree | flush what the actors hold |
| `close-resources` | after every actor has stopped | close what the actors shared |

The tasks of one phase run at the same time, and the next phase starts when
they have all finished. In the four phases before the tree every actor is
still alive, so a task there can `tell` or `ask` one.

```python
--8<-- "examples/tapio_examples/shutdown_phases.py"
```

The phases share the one `shutdown_timeout` deadline with the tree. A task
still running when the deadline passes is cancelled, and the warning names it.
A phase that only starts after the deadline still gives its tasks one second,
so a quick close is not skipped because an earlier phase was slow. A task that
raises is logged, and shutdown carries on with the next task and the next
phase. Each phase can add at most two seconds past the deadline: one to wait,
and one for a cancelled task to clean up. A failure that escalates past a
guardian runs the phases too, with every actor except the ones that failed
still alive, since it shuts the system down the same way `terminate` does.

A task is added before shutdown begins. `on_shutdown` raises
`ActorSystemTerminating` once it has, and `ValueError` for a name that is
empty or already used in that phase.

## Where messages go when nobody takes them

A `tell` never blocks and never raises about the recipient, so an undelivered
message is not an exception. It becomes a **dead letter**: an event carrying
the message, the intended recipient and a reason.

```python
--8<-- "examples/tapio_examples/dead_letters.py"
```

Subscribing to that stream is what makes an absence observable. Without it,
"the message was dropped" and "the code never ran" look identical from
outside, which is why this is a stream rather than only a log line.

An actor's `tell` can be the subscriber. Unsubscribe it when that actor stops:
from then on each dead letter makes a second one, addressed to the stopped
actor. The second one is counted and logged, but no subscriber is told of it.
