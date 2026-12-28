"""Applying a supervision decision to an actor that failed.

[supervision][tapio.actor.supervision] is what a user writes: a strategy, and
the decision in it. This module is what the runtime does with one. It finds
the layer that governs a failure, counts the restart against that layer's
budget, and takes the steps the decision calls for in order.

It does not know what the steps are made of. The cell holds the behavior, the
children, the timers and the mailbox, so the cell knows what an incarnation
owns and how to end one. The supervisor asks for that through
`SupervisedActor`, and touches nothing else on the cell.
"""

import asyncio
import random
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from typing import Protocol, final

from tapio.actor.restarts import RestartLog
from tapio.actor.supervision import Decision, SupervisorStrategy
from tapio.logging import ActorLogAdapter

__all__ = ["SupervisedActor", "Supervisor", "SupervisorLayer"]


@final
@dataclass(frozen=True, slots=True)
class SupervisorLayer:
    """One `supervise(...).on_failure(...)` layer, as the runtime holds it.

    It is a value, because it is the key restarts are counted under. A restart
    evaluates the behavior again, and the layer that comes out has to be equal
    to the one the restart was counted against.
    """

    on: type[Exception] | tuple[type[Exception], ...]
    """Which failures this layer governs."""

    strategy: SupervisorStrategy
    """What it decides about them."""


_UNSUPERVISED = SupervisorLayer(on=Exception, strategy=SupervisorStrategy.stop())
"""The layer a failure nobody wrote a strategy for falls back to.

Stop rather than restart: an actor that failed for a reason nobody anticipated
is in a state nobody described, and restarting it on a loop turns one bug into
a busy one.
"""


class SupervisedActor(Protocol):
    """The steps a decision is made of, which the failed actor supplies."""

    @property
    def log(self) -> ActorLogAdapter:
        """The failed actor's own logger."""
        ...

    def describe_current(self) -> str:
        """Name what the actor was handling when it failed, for a log line."""
        ...

    async def end_incarnation(self) -> None:
        """Release everything that belongs to the incarnation that failed."""
        ...

    async def wait_out(self, seconds: float) -> bool:
        """Wait before a restart.

        Returns:
            `False` when a stop arrived first. The actor has then finished, and
            nothing more is to be done with it.
        """
        ...

    def begin_incarnation(self) -> bool:
        """Build and install the behavior the actor was spawned with.

        Returns:
            `False` when what was built is `stopped()`.

        Raises:
            Exception: Whatever a factory raised.
        """
        ...

    def fail_parent(self, error: Exception) -> None:
        """Make this failure the parent's own."""
        ...

    async def stop_self(self) -> None:
        """Stop the actor, with its children first."""
        ...


@final
class Supervisor:
    """The strategies one actor runs under, and what each has spent."""

    __slots__ = ("_actor", "_layers", "_now", "_restarts")

    def __init__(self, actor: SupervisedActor, now: Callable[[], float]) -> None:
        """Start with no strategy, under which every failure stops the actor.

        Args:
            actor: The actor whose failures are decided here.
            now: The clock restarts are counted by.
        """
        self._actor = actor
        self._now = now
        self._layers: tuple[SupervisorLayer, ...] = ()
        # Per layer, not per actor. Each brings its own limit, window and
        # backoff, and they are separate budgets: one layer's failures must
        # not spend, prune or count against another's. The log outlives a
        # restart, since it is what a restart is counted in.
        self._restarts = RestartLog()

    def govern(self, layers: Iterable[SupervisorLayer]) -> None:
        """Replace the strategies in force.

        Args:
            layers: The new ones, outermost first.
        """
        self._layers = tuple(layers)

    async def decide(self, error: Exception) -> None:
        """Turn a failure into a decision, and carry it out.

        Args:
            error: What the actor raised, or what a child escalated to it.
        """
        actor = self._actor
        layer = self._layer_for(error)
        match layer.strategy.decision:
            case Decision.RESUME:
                actor.log.warning(
                    "resumed after a failure in %s",
                    actor.describe_current(),
                    exc_info=error,
                )
            case Decision.RESTART:
                await self._restart(error, layer)
            case Decision.STOP:
                actor.log.error(
                    "stopping after a failure in %s",
                    actor.describe_current(),
                    exc_info=error,
                )
                await actor.stop_self()
            case Decision.ESCALATE:
                actor.fail_parent(error)
                await actor.stop_self()

    def _layer_for(self, error: Exception) -> SupervisorLayer:
        """Find the layer governing a failure, outermost wrapper first.

        The layer rather than its strategy, because it is also the key a
        restart is counted under. Two layers can decide the same thing and
        still hold separate budgets.
        """
        for layer in self._layers:
            if isinstance(error, layer.on):
                return layer
        return _UNSUPERVISED

    async def _restart(self, error: Exception, layer: SupervisorLayer) -> None:
        """Rebuild the actor from the behavior it was spawned with.

        Watchers are told nothing, because the ref, the path and the uid are
        unchanged, and only the incarnation behind them is new.
        """
        actor = self._actor
        strategy = layer.strategy
        if not self._restarts.record(layer, strategy, self._now()):
            actor.log.error(
                "restart limit of %d in %s is exhausted; stopping",
                strategy.max_restarts,
                strategy.window,
                exc_info=error,
            )
            await actor.stop_self()
            return

        actor.log.warning(
            "restarting after a failure in %s",
            actor.describe_current(),
            exc_info=error,
        )
        # Before the backoff, so that nothing the failed incarnation held stays
        # held while the actor waits.
        await actor.end_incarnation()

        if strategy.backoff is not None:
            delay = strategy.backoff.delay(
                self._restarts.count(layer),
                jitter=random.random(),  # noqa: S311 - spreads restarts, not a secret
            )
            actor.log.debug("backing off for %.3fs before restarting", delay)
            if not await actor.wait_out(delay):
                return

        try:
            running = actor.begin_incarnation()
        except (Exception, asyncio.CancelledError):
            # A factory never awaits, so a `CancelledError` here is something
            # it read, not this task being cancelled.
            #
            # The behavior itself cannot be rebuilt, so there is nothing to
            # restart into. Failing the restart the same way twice is a loop,
            # and stopping is the honest end of it.
            actor.log.exception("failed while restarting; stopping")
            await actor.stop_self()
            return
        if not running:
            await actor.stop_self()
