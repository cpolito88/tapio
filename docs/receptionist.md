# Finding actors

An actor that wants to talk to another needs a ref to it. Usually the ref is
passed in: the parent spawned the child, or a request carried a `reply_to`. When
neither is true, the receptionist is how one actor finds another. It finds them
by the service they offer rather than by where they sit in the tree.

```python
--8<-- "examples/tapio_examples/receptionist.py"
```

## Service keys

A [ServiceKey][tapio.actor.receptionist.ServiceKey] names a service and says
what its providers accept: `ServiceKey("pricing", Quote)`. Two keys are the same
key when both the name and the message type are the same. So a `pricing` key
for `Quote` and a `pricing` key for `Refund` list different providers, and the
refs a listing hands back can be typed by the key without a cast.

A type checker reads the message type off a single class. It cannot read it off
a union, so a key for a union is annotated, as the example does with
`ServiceKey[Quote | Close]`.

Define a key once, at module level, and import it from the providers and from
the actors that look for them.

## Registering, finding, and subscribing

Every system runs one receptionist, at `/system/receptionist`. Inside an actor
it is `ctx.receptionist`, and outside one it is `system.receptionist`. The
commands are built by [Receptionist][tapio.actor.receptionist.Receptionist]:

| Command | What it does |
|---|---|
| `Receptionist.register(key, ref)` | adds a provider, and replies `Registered` if given a `reply_to` |
| `Receptionist.deregister(key, ref)` | removes a provider that keeps running, and replies `Deregistered` if given a `reply_to` |
| `Receptionist.find(key, reply_to)` | replies once with a `Listing` of the current providers |
| `Receptionist.subscribe(key, ref)` | sends a `Listing` now, then again each time the providers change |
| `Receptionist.unsubscribe(key, ref)` | stops the listings for a subscriber that keeps running |

The commands are built by functions rather than written as message classes,
because a function can tie the ref to the key. A type checker then rejects a
provider that does not accept what the key says it accepts.

A [Listing][tapio.actor.receptionist.Listing] gives its refs through
`listing.instances(key)`, typed by the key. A subscriber of several keys tells
its listings apart with `listing.is_for(key)`.

## Nothing has to deregister

The receptionist watches every provider, so a provider that stops is removed
from the listing, and every subscriber is told. It watches every subscriber
too, and forgets one that stops. Deregistering is only for a provider that keeps
running and wants to stop offering the service.

A message adapter works as a provider and as a subscriber. It is removed when it
is released, or when the actor that owns it stops. A restart does neither. An
actor that makes the adapter in its `setup` makes another one each time it
restarts, so it should release the previous one in `PreRestart`:

```python
--8<-- "tests/docs/test_receptionist_page.py:adapter"
```

Without the release, each restart leaves one more entry for the same actor.

A ref that cannot be watched, such as a dead-letter ref, is refused with a
warning. It is never listed and gets no `Registered` reply, since nothing could
remove it again.

A subscriber is sent a listing only when the providers are different from the
last listing it was sent. Registering a provider twice lists it once, and tells
nobody anything the second time. The exception is a subscriber that subscribes
again: it is sent the current listing again. An actor that subscribes in its
`setup` therefore learns the providers again after a restart.

A subscriber whose mailbox is full does not lose the listing. The receptionist
sends it the current one again until there is room. That works for a mailbox
that refuses a message, `OverflowStrategy.FAIL`. One that drops messages does not
tell the sender, so a listing can be lost there.

## In a cluster

On a clustered system the listing covers every member. Nothing changes in how
an actor registers, finds or subscribes. The receptionist on each node talks to
the receptionist on every other member, and the application never sees that
traffic.

Each node is the only writer of its own registrations. It sends all of them to
every other member when they change, to a member when it joins, and again every
[receptionist_sync_interval][tapio.settings.ClusterSettings.receptionist_sync_interval].
A node replaces what it holds for a member with each newer set it receives, so
there is nothing to merge. Changes made within 50 milliseconds of each other are
sent together, so a node that registers thousands of actors at start does not
send its whole set once for each. The periodic send is there because a send is
at-most-once: an update lost with a link would otherwise stay lost until the
next change.

Membership decides whose providers are listed:

- A member that is removed has its providers dropped, whether it left or was
  downed.
- A member that becomes unreachable has its providers dropped at once, because
  a node that nobody can hear is not one to send work to. When it answers again,
  its providers come back.
- A member that restarts is a new incarnation. What the previous one registered
  is dropped when the new one appears.

The commands themselves do not cross a link. Each node's actors talk to their
own node's receptionist, and a subscriber must be an actor on that node. This is
the same rule cluster events follow. A listing on one node can hold refs to
actors on any member, and a `tell` to one of those goes over the link like any
other remote send.

A key is matched across nodes by its name and by the qualified name of its
message type, `module.QualName`, compared as text. The type is never imported
from that text. So every node has to declare a key with the same name and the
same class in the same module, and a provider's messages have to be registered
with `@register_message()` for another node to send them, as for any remote
send.

## Testing

[BehaviorTestKit][tapio.testkit.behavior.BehaviorTestKit] records what a
behavior tells the receptionist in `receptionist_inbox`, so registering can be
tested with no system at all. [Testing](testing.md) shows how.
