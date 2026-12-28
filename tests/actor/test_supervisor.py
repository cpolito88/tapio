"""The steps a supervision decision takes, and the order it takes them in."""

import asyncio
import logging
from datetime import timedelta

import pytest

from tapio.actor import ActorPath, Backoff, SupervisorStrategy
from tapio.actor.supervisor import Supervisor, SupervisorLayer
from tapio.logging import actor_logger

WAIT = Backoff(
    min_backoff=timedelta(seconds=1),
    max_backoff=timedelta(seconds=30),
    random_factor=0.0,
)


class Steps:
    """An actor that records what it is asked to do."""

    def __init__(
        self,
        *,
        stopped_while_waiting: bool = False,
        begins: bool | BaseException = True,
    ) -> None:
        """Decide how the wait and the rebuild turn out."""
        self.taken: list[str] = []
        self.log = actor_logger(ActorPath("test").child("steps"))
        self._stopped_while_waiting = stopped_while_waiting
        self._begins = begins

    def describe_current(self) -> str:
        return "Boom"

    async def end_incarnation(self) -> None:
        self.taken.append("end")

    async def wait_out(self, seconds: float) -> bool:
        self.taken.append(f"wait {seconds:g}")
        return not self._stopped_while_waiting

    def begin_incarnation(self) -> bool:
        self.taken.append("begin")
        if isinstance(self._begins, BaseException):
            raise self._begins
        return self._begins

    def fail_parent(self, error: Exception) -> None:
        self.taken.append(f"fail parent with {error}")

    async def stop_self(self) -> None:
        self.taken.append("stop")


def under(actor: Steps, *layers: SupervisorLayer) -> Supervisor:
    supervisor = Supervisor(actor, now=lambda: 0.0)
    supervisor.govern(layers)
    return supervisor


def every(strategy: SupervisorStrategy) -> SupervisorLayer:
    return SupervisorLayer(Exception, strategy)


@pytest.mark.parametrize(
    ("strategy", "steps"),
    [
        (SupervisorStrategy.resume(), []),
        (SupervisorStrategy.stop(), ["stop"]),
        (SupervisorStrategy.escalate(), ["fail parent with boom", "stop"]),
        (SupervisorStrategy.restart(), ["end", "begin"]),
        (SupervisorStrategy.restart(backoff=WAIT), ["end", "wait 1", "begin"]),
    ],
    ids=["resume", "stop", "escalate", "restart", "restart-with-backoff"],
)
async def test_each_decision_takes_its_steps_in_order(
    strategy: SupervisorStrategy, steps: list[str]
):
    actor = Steps()

    await under(actor, every(strategy)).decide(ValueError("boom"))

    assert actor.taken == steps


async def test_a_failure_no_layer_governs_stops_the_actor():
    actor = Steps()
    layer = SupervisorLayer(KeyError, SupervisorStrategy.restart())

    await under(actor, layer).decide(ValueError("boom"))

    assert actor.taken == ["stop"]


async def test_the_first_layer_that_matches_decides():
    actor = Steps()
    inner = every(SupervisorStrategy.stop())
    outer = SupervisorLayer(ValueError, SupervisorStrategy.restart())

    await under(actor, outer, inner).decide(ValueError("boom"))

    assert actor.taken == ["end", "begin"]


async def test_an_exhausted_limit_stops_without_ending_the_incarnation():
    # `stop_self` delivers `PostStop`. `PreRestart` before it would release
    # the same resources twice.
    actor = Steps()
    supervisor = under(actor, every(SupervisorStrategy.restart(max_restarts=1)))
    await supervisor.decide(ValueError("one"))
    actor.taken.clear()

    await supervisor.decide(ValueError("two"))

    assert actor.taken == ["stop"]


async def test_a_restart_keeps_its_count_when_the_layers_are_declared_again():
    # A restart evaluates the behavior again, which declares an equal layer.
    actor = Steps()
    supervisor = under(actor, every(SupervisorStrategy.restart(max_restarts=1)))
    await supervisor.decide(ValueError("one"))
    supervisor.govern([every(SupervisorStrategy.restart(max_restarts=1))])
    actor.taken.clear()

    await supervisor.decide(ValueError("two"))

    assert actor.taken == ["stop"]


async def test_each_restart_waits_longer_than_the_last():
    actor = Steps()
    supervisor = under(actor, every(SupervisorStrategy.restart(backoff=WAIT)))

    for _ in range(3):
        await supervisor.decide(ValueError("boom"))

    waits = [step for step in actor.taken if step.startswith("wait")]
    assert waits == ["wait 1", "wait 2", "wait 4"]


async def test_an_actor_stopped_during_the_wait_is_left_alone():
    actor = Steps(stopped_while_waiting=True)
    strategy = SupervisorStrategy.restart(backoff=WAIT)

    await under(actor, every(strategy)).decide(ValueError("boom"))

    assert actor.taken == ["end", "wait 1"]


async def test_a_restart_into_a_stopped_behavior_stops_the_actor():
    actor = Steps(begins=False)

    await under(actor, every(SupervisorStrategy.restart())).decide(ValueError("boom"))

    assert actor.taken == ["end", "begin", "stop"]


@pytest.mark.parametrize(
    "error",
    [OSError("no route"), asyncio.CancelledError("no route")],
    ids=["raised", "read-from-something-cancelled"],
)
async def test_a_behavior_that_cannot_be_rebuilt_stops_the_actor(
    error: BaseException, caplog: pytest.LogCaptureFixture
):
    actor = Steps(begins=error)

    with caplog.at_level(logging.ERROR):
        await under(actor, every(SupervisorStrategy.restart())).decide(
            ValueError("boom")
        )

    assert actor.taken == ["end", "begin", "stop"]
    assert "no route" in caplog.text
