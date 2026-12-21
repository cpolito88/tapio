"""Shutdown phases: the work a service does around stopping its actors.

Stopping the actor tree is one step of shutting a service down. The steps
around it have an order that matters:

1. stop accepting new requests;
2. let the requests in flight finish;
3. leave the cluster, so a singleton and the routers move elsewhere first;
4. stop the actors;
5. close what the actors used, such as connection pools.

[ShutdownPhase][tapio.actor.shutdown.ShutdownPhase] names those steps, and
[ActorSystem.on_shutdown][tapio.actor.system.ActorSystem.on_shutdown] registers
an async task in one of them:

```python
system.on_shutdown(ShutdownPhase.SERVICE_UNBIND, "http", server.stop_accepting)
system.on_shutdown(ShutdownPhase.CLOSE_RESOURCES, "db", pool.close)
```

`terminate` runs the phases in order, stops the tree between
`BEFORE_ACTORS_STOP` and `CLOSE_RESOURCES`, and waits for each phase to finish
before it starts the next. The tasks of one phase run at the same time, since
nothing orders them. A shutdown that begins because a failure escalated past a
guardian runs the same phases.

The list is fixed on purpose. A graph of phases that users define would be more
general, and harder to reason about, and these five cover the sequence above.

**One deadline.** Every phase runs against the deadline the tree already races,
taken from [shutdown_timeout][tapio.settings.TapioSettings.shutdown_timeout]
when shutdown begins. A task still running at the deadline is cancelled, and it
has [CANCEL_GRACE][tapio.actor.shutdown.CANCEL_GRACE] to finish its cleanup.
A phase that starts after the deadline has passed still runs, for at most the
grace, so a phase that ran long cannot stop the pools from being closed. So the
worst case is `shutdown_timeout`, plus at most two graces for each phase, plus
the one grace the tree has.

**Failures do not stop shutdown.** A task that raises is logged with its
traceback, and one that runs out of time is logged by name. The other tasks in
its phase carry on, and the next phase still runs.
"""

import asyncio
from collections.abc import Awaitable, Callable
from enum import StrEnum
from typing import Final, TypeAlias

from tapio.dispatch.dispatcher import Dispatcher
from tapio.dispatch.tasks import cancel_and_wait
from tapio.logging import ActorLogAdapter

__all__ = [
    "AFTER_THE_TREE",
    "BEFORE_THE_TREE",
    "CANCEL_GRACE",
    "ShutdownPhase",
    "ShutdownTask",
    "ShutdownTasks",
]

CANCEL_GRACE: Final = 1.0
"""Seconds a task cancelled at the shutdown deadline has to finish.

Cancelling a handler or a shutdown task runs its `finally` blocks and
`__aexit__` methods, and those can await, for example to close an HTTP client.
Shutdown waits this long for that cleanup. A task still running after that is
abandoned: it stays cancelled, but `terminate` no longer waits for it. Without
a bound, a task that catches its cancellation and carries on would hold
`terminate` forever.
"""


class ShutdownPhase(StrEnum):
    """The steps of a shutdown, in the order `terminate` runs them."""

    SERVICE_UNBIND = "service-unbind"
    """Stop accepting new work: close a listening socket, leave a load balancer."""

    SERVICE_REQUESTS_DONE = "service-requests-done"
    """Wait for the work already accepted to finish."""

    CLUSTER_LEAVE = "cluster-leave"
    """Leave the cluster. A [Cluster][tapio.cluster.cluster.Cluster] registers
    its own leave here, so a singleton and the routers move to another member
    before this node goes away."""

    BEFORE_ACTORS_STOP = "before-actors-stop"
    """The last moment every actor is still running, for a final flush."""

    CLOSE_RESOURCES = "close-resources"
    """After every actor has stopped: close what they used, such as a pool."""


BEFORE_THE_TREE: Final = (
    ShutdownPhase.SERVICE_UNBIND,
    ShutdownPhase.SERVICE_REQUESTS_DONE,
    ShutdownPhase.CLUSTER_LEAVE,
    ShutdownPhase.BEFORE_ACTORS_STOP,
)
"""The phases that run while the actors are still running, in order."""

AFTER_THE_TREE: Final = (ShutdownPhase.CLOSE_RESOURCES,)
"""The phases that run once every actor has stopped, in order."""

ShutdownTask: TypeAlias = Callable[[], Awaitable[None]]
"""What a phase runs: called with no arguments, and awaited."""


class ShutdownTasks:
    """The tasks one system has registered, by phase, and how they are run."""

    __slots__ = ("_dispatcher", "_log", "_system", "_tasks")

    def __init__(
        self, *, system: str, dispatcher: Dispatcher, log: ActorLogAdapter
    ) -> None:
        """Start with no tasks in any phase.

        Args:
            system: The system name, for the names of the tasks it runs.
            dispatcher: The loop the tasks run on, and its clock.
            log: Where a failed or late task is reported.
        """
        self._system = system
        self._dispatcher = dispatcher
        self._log = log
        self._tasks: dict[ShutdownPhase, dict[str, ShutdownTask]] = {
            phase: {} for phase in ShutdownPhase
        }

    def add(self, phase: ShutdownPhase, name: str, task: ShutdownTask) -> None:
        """Register a task in a phase.

        Args:
            phase: When it runs.
            name: What the log calls it. Unique within the phase.
            task: What runs.

        Raises:
            ValueError: If the name is empty, or the phase already has a task
                by that name.
        """
        if not name:
            msg = "a shutdown task needs a name, for the log to report it by"
            raise ValueError(msg)
        tasks = self._tasks[ShutdownPhase(phase)]
        if name in tasks:
            msg = (
                f"the {phase} phase already has a shutdown task named {name!r}. "
                "Two tasks under one name could not be told apart in the log, "
                "so give the second one its own name"
            )
            raise ValueError(msg)
        tasks[name] = task

    def names(self, phase: ShutdownPhase) -> tuple[str, ...]:
        """The tasks registered in a phase, in the order they were added."""
        return tuple(self._tasks[phase])

    async def run(self, phase: ShutdownPhase, *, deadline: float) -> None:
        """Run every task of one phase, and return once they have all ended.

        Args:
            phase: The phase to run.
            deadline: The shutdown deadline, on the dispatcher's clock.
        """
        tasks = self._tasks[phase]
        if not tasks:
            return
        now = self._dispatcher.now
        self._log.debug("shutdown phase %s: %d task(s)", phase, len(tasks))
        running = {
            self._dispatcher.spawn_task(
                self._guarded(phase, name, task),
                name=f"tapio-shutdown:{self._system}:{phase}:{name}",
            ): name
            for name, task in tasks.items()
        }
        # A phase that starts after the deadline still gets the grace, so a
        # phase that ran long cannot stop the ones after it from running.
        limit = max(deadline, now() + CANCEL_GRACE)
        _, pending = await asyncio.wait(running, timeout=max(limit - now(), 0.0))
        if not pending:
            return
        late = list(pending)
        for task in late:
            self._log.warning(
                "shutdown task %r in %s did not finish by the shutdown deadline; "
                "cancelled",
                running[task],
                phase,
            )
        finished = await asyncio.gather(
            *(cancel_and_wait(task, timeout=CANCEL_GRACE) for task in late)
        )
        for task, ended in zip(late, finished, strict=True):
            if not ended:
                self._log.warning(
                    "shutdown task %r in %s was still running %gs after it was "
                    "cancelled; abandoned",
                    running[task],
                    phase,
                    CANCEL_GRACE,
                )

    async def _guarded(
        self, phase: ShutdownPhase, name: str, task: ShutdownTask
    ) -> None:
        """Run one task, logging a failure rather than raising it.

        A failure is about that one task, and raising it would end the phase
        for every other task in it.
        """
        try:
            await task()
        except Exception:
            self._log.exception("shutdown task %r in %s failed", name, phase)

    def __repr__(self) -> str:
        """Render how many tasks are registered."""
        count = sum(len(tasks) for tasks in self._tasks.values())
        return f"ShutdownTasks({self._system!r}, {count} task(s))"
