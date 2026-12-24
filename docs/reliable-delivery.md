# Reliable delivery

Delivery across a link is at-most-once. A frame that is lost is not sent again,
and nobody is told that it was lost. The [remoting page](remoting.md) says that
upgrading this guarantee belongs to your protocol, because only you know which
of your messages are safe to repeat. This page shows how to do it, and where the
result stops.

The pattern gives **at-least-once delivery with deduplication**. Every command
reaches the receiver one or more times, and the receiver applies it once. It is
not exactly-once delivery: the receiver does get copies, and the pattern makes
them harmless.

Everything below is taken from one runnable example. An outbox on one node sends
charges to a ledger on another. The example takes the charges through a slow
write, a partition and a restart of the ledger, and the balance comes out right
each time.

```bash
uv run python -m tapio_examples.reliable_delivery
```

## Two numbers on every command

```python
--8<-- "examples/tapio_examples/reliable_delivery.py:messages"
```

A charge carries an **idempotency key** and a **sequence number**, and they do
different jobs.

The key names the charge itself. The application chooses it from what the
charge means, such as an order number, so that every copy of one charge has the
same key and two different charges never share one. The receiver uses it to
tell a repeat from a new charge.

The sequence number names one send from this outbox. The receiver echoes it in
the acknowledgement, so the sender knows which pending charge the ack answers.

`Charge` and `Ack` are registered with `@register_message()`, because they
cross the link. The outbox's own messages, `Send`, `Resend` and `Retarget`, stay
on its node and need no registration.

## The receiver applies a key once

```python
--8<-- "examples/tapio_examples/reliable_delivery.py:receiver"
```

The ledger looks the key up before it does anything. A new key is applied, and
the key is recorded together with the result. A key it has seen before is not
applied again. The ledger answers it with the result the first copy produced, so
the sender gets the same answer whichever copy it hears back from.

Four things about this half decide whether the pattern works:

- **The record and the effect are written together.** If the balance could
  change without the key being recorded, a resend after a crash between the two
  would be applied twice. With a database, that means one transaction.
- **The record outlives the process.** The example passes the store in from
  outside, the way a database would sit outside the process. A record kept only
  in the actor's memory is lost on a restart, and a resend would then be applied
  again.
- **The check and the write cannot interleave.** An actor handles one message at
  a time, so two copies of one charge cannot both pass the check. Several
  receivers sharing one store do not have that guarantee, and the store has to
  enforce it instead, for example with a unique constraint on the key.
- **The record grows.** A key has to be kept for as long as some sender might
  still resend it. Keep keys for longer than the longest time a sender keeps
  trying, and then expire them.

## The sender keeps a command until it is acknowledged

```python
--8<-- "examples/tapio_examples/reliable_delivery.py:sender"
```

The outbox gives each charge the next sequence number and keeps it in a table of
pending charges. It sends the charge and starts a timer for that number. Each
time the timer fires before an ack has arrived, the outbox sends the charge
again. An ack removes the charge from the table and cancels its timer.

An ack can arrive for a charge that is no longer pending, because a resend
produced a second ack. The outbox ignores it. A timer tick can also lose its race
with an ack that is already in the mailbox, and the outbox ignores that too.

`RESEND_AFTER` should be longer than a normal round trip plus the time the
receiver takes to apply a command. A shorter one is not wrong, since the
receiver deduplicates, but it sends copies that nobody needed.

The pending table is in memory, so a crash of the sender loses it. A charge that
was pending at that moment is never resent. If that matters, write each command
to durable storage before sending it, and reload the pending ones when the
sender starts. The keys make it safe to resend all of them.

The example resends for as long as the ledger is reachable. A real sender
usually also gives up after some number of attempts or some amount of time, and
reports the failure. Giving up does not tell you that the command was not
applied. It tells you that no ack arrived.

## A slow receiver

```python
--8<-- "examples/tapio_examples/reliable_delivery.py:slow"
```

Nothing is lost here. The store takes 300 ms to write, so the ack arrives after
the outbox has already resent the charge. The copies queue up in the ledger's
mailbox behind the first one, and each finds the key already recorded. How many
copies arrive depends on timing. The balance does not.

This is the case that makes deduplication necessary even on a network that
never loses a frame. From the sender's side, a slow receiver and a lost message
look the same.

## When the peer becomes unreachable

```python
--8<-- "examples/tapio_examples/reliable_delivery.py:partition"
```

During the partition every copy of the charge is lost. When the silence window
runs out, both nodes quarantine each other, and the outbox's watch on the ledger
delivers `Terminated`. The outbox stops its timers, because a send to a
quarantined peer only becomes a dead letter. It keeps the charge.

A charge that is pending at this point is in an unknown state. It may have been
lost on the way, or the ledger may have applied it and the ack may have been
lost on the way back. The sender cannot tell which, and it does not need to:
because of the key, sending it again is safe in both cases.

Recovery from a quarantine is explicit, as
[When a node stops answering](unreachable.md#recovery-is-explicit) explains. The
ledger's node calls `clear_quarantine`, the outbox's node calls `reconnect`, and
the outbox is given the ledger again and resends what is pending. The ledger is
the same incarnation, so the ref from before the partition still reaches it.

In a cluster, a node lifts the quarantine on its own members, so nobody calls
`clear_quarantine` or `reconnect` for them. The sender still has to resend what
is pending.

## When the peer restarts at the same address

```python
--8<-- "examples/tapio_examples/reliable_delivery.py:restart"
```

When the ledger's system terminates, its link closes and the outbox gets
`Terminated`. A charge sent while the ledger is down waits in the pending table.

The new ledger listens at the same address, but it is a new incarnation with a
new uid. A ref from before the restart reaches nothing there: its messages
become dead letters on the new node. So the sender needs a new ref. Here `main`
resolves one and hands it to the outbox. In a cluster, the
[receptionist](receptionist.md) is the usual way to find the new provider.

The store outlived the old process, so the new ledger still knows every key the
old one applied. A charge that the old ledger applied just before it stopped,
and that the sender resends because its ack never arrived, is answered from the
record and not applied twice.

## Where the pattern stops

- **The effect happens once, and delivery does not.** The receiver gets copies,
  and the key record turns them into no-ops. That only covers effects written in
  the same transaction as the record.
- **An effect outside the store is not covered.** If applying a charge also
  sends an email or calls another service, the key record does not stop that
  call from being repeated. Pass the key on, so that the next service can
  deduplicate too, or make the call from something that reads the store after
  the transaction has committed.
- **Order is not kept.** A resent charge can arrive after a charge that was sent
  later. Charges to a balance can be applied in any order, so the example does
  not need order. A receiver that does need it has to hold commands back until
  the earlier sequence numbers have arrived, and the sequence numbers then have
  to survive a restart of the sender.
- **The sender's memory is a single point of loss** unless the pending commands
  are stored durably, as described above.

tapio does not ship a delivery controller that does this for you. This page is
the pattern written out in application code. Whether the library should provide
a generic version is a separate decision, best taken once the pattern has been
used.
