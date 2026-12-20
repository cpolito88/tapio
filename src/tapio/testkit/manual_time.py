"""Manual time: a clock that moves only when the test moves it.

A test of anything time-driven has to wait for it. A 30 second timer, a
restart backoff or an ask deadline either slows the suite or gets shortened to
a value that only works on a fast machine. Manual time removes
the wait. The test says how much time passes, and everything that was due in
that time happens, in order, before the call returns.

```python
async def test_a_reminder(manual_time, actor_system, make_probe):
    probe = make_probe(Reminded)
    actor_system.spawn(reminder(timedelta(minutes=5), probe.ref), "reminder")

    await manual_time.advance(timedelta(minutes=4))
    await probe.expect_no_message()

    await manual_time.advance(timedelta(minutes=1))
    await probe.expect_message(Reminded())
```

The test runs on a [ManualTimeLoop][tapio.testkit.manual_time.ManualTimeLoop].
Its `time()` returns a virtual clock that starts at zero and stands still until
[ManualTime.advance][tapio.testkit.manual_time.ManualTime.advance] moves it.
The runtime reads time from the loop and nowhere else, so timers, ask
deadlines, restart backoff, heartbeats and the shutdown deadline
all follow the virtual clock. Nothing in the runtime knows the difference.

The waits of a [TestProbe][tapio.testkit.probe.TestProbe] are the exception.
They stay in real time, the way a stopwatch held by the test would. A probe
waiting for a message that never comes therefore still fails after its real
deadline, rather than waiting for virtual time that nobody will move.

Three limits follow from a clock that only the test moves:

- A loop that is idle while virtual time stands still can only be woken by
  I/O or by a probe's real deadline. If neither comes within the stall
  timeout, the loop raises
  [TimeStalledError][tapio.testkit.manual_time.TimeStalledError] instead of
  hanging. That usually means the test awaited something that only a timer
  could finish, such as an `ask`, directly. Await it through
  [ManualTime.advance_until][tapio.testkit.manual_time.ManualTime.advance_until]
  instead.
- Work in another thread is not waited for. `advance` returns once the loop
  has nothing left to run at the new time, and a thread may still be busy.
- Real sockets do not follow the virtual clock, so remoting tests keep real
  time.
"""

import asyncio
import contextlib
import heapq
import itertools
import selectors
import time
from collections.abc import Awaitable, Callable, Mapping
from datetime import timedelta
from typing import TYPE_CHECKING, Any, TypeVar

from tapio.actor.system import ActorSystem

if TYPE_CHECKING:
    from _typeshed import FileDescriptorLike

__all__ = [
    "DEFAULT_STALL_TIMEOUT",
    "ManualTime",
    "ManualTimeLoop",
    "RealTimer",
    "TimeStalledError",
    "terminate_system",
    "within_real_time",
]

T = TypeVar("T")

DEFAULT_STALL_TIMEOUT = timedelta(seconds=10)
"""How long a loop may sit idle, with virtual time frozen, before it gives up.

Long enough for a slow thread or a loopback handshake to finish. Short enough
that a test which forgot to advance the clock fails while you still remember
writing it.
"""

_TEARDOWN_MARGIN = timedelta(seconds=5)
"""How far past its shutdown deadline a system may take to terminate.

A handler cancelled at the deadline gets a grace period after it. The margin
covers that, so a teardown reports the shutdown finishing, not a timeout.
"""

_SelectResult = list[tuple[selectors.SelectorKey, int]]

_RESOLUTION = time.get_clock_info("monotonic").resolution
"""The granularity the event loop allows when it decides a timer is due."""


class TimeStalledError(RuntimeError):
    """The loop is waiting for virtual time, and nothing is advancing it."""


class RealTimer:
    """A callback scheduled in real time on a manual-time loop."""

    __slots__ = ("_callback", "_cancelled")

    def __init__(self, callback: Callable[[], None]) -> None:
        """Hold the callback until the timer fires or is cancelled."""
        self._callback = callback
        self._cancelled = False

    def cancel(self) -> None:
        """Stop the callback from running. Calling this twice is harmless."""
        self._cancelled = True

    @property
    def cancelled(self) -> bool:
        """Whether `cancel` was called."""
        return self._cancelled

    def _run(self) -> None:
        # Checked again here, not only when the timer is due: `cancel` can be
        # called after the callback was queued and before the loop runs it.
        if not self._cancelled:
            self._callback()


class _Selector(selectors.BaseSelector):
    """The loop's real selector, with the idle case handed to the loop.

    The event loop asks its selector to block whenever it has nothing ready to
    run. That is exactly the moment virtual time may move, so the selector is
    where the clock hooks in. Everything else is delegated unchanged.
    """

    def __init__(self, inner: selectors.BaseSelector) -> None:
        self._inner = inner
        self._select: Callable[[selectors.BaseSelector, float | None], _SelectResult]
        self._select = lambda selector, timeout: selector.select(timeout)

    def bind(
        self,
        select: Callable[[selectors.BaseSelector, float | None], _SelectResult],
    ) -> None:
        self._select = select

    def register(
        self, fileobj: "FileDescriptorLike", events: int, data: Any = None
    ) -> selectors.SelectorKey:
        return self._inner.register(fileobj, events, data)

    def unregister(self, fileobj: "FileDescriptorLike") -> selectors.SelectorKey:
        return self._inner.unregister(fileobj)

    def modify(
        self, fileobj: "FileDescriptorLike", events: int, data: Any = None
    ) -> selectors.SelectorKey:
        return self._inner.modify(fileobj, events, data)

    def select(self, timeout: float | None = None) -> _SelectResult:
        return self._select(self._inner, timeout)

    def get_map(self) -> Mapping["FileDescriptorLike", selectors.SelectorKey]:
        return self._inner.get_map()

    def close(self) -> None:
        self._inner.close()


class ManualTimeLoop(asyncio.SelectorEventLoop):
    """An event loop whose clock moves only when a test advances it.

    Pass the class itself wherever a loop factory is taken, such as
    `asyncio.Runner(loop_factory=ManualTimeLoop)` or a
    `pytest_asyncio_loop_factories` hook. Get the handle a test uses with
    [ManualTime.of_running_loop][tapio.testkit.manual_time.ManualTime.of_running_loop],
    or ask for the `manual_time` fixture.
    """

    def __init__(self, *, stall_timeout: timedelta = DEFAULT_STALL_TIMEOUT) -> None:
        """Create the loop, with its virtual clock at zero.

        Args:
            stall_timeout: How long the loop may wait in real time, idle and
                with virtual time frozen, before it raises
                [TimeStalledError][tapio.testkit.manual_time.TimeStalledError].
        """
        # Set before the base class runs, in case anything it does reads the
        # clock.
        self._now = 0.0
        self._target: float | None = None
        self._until: asyncio.Future[Any] | None = None
        self._arrived: asyncio.Future[None] | None = None
        self._real: list[tuple[float, int, RealTimer]] = []
        self._order = itertools.count()
        self._stall = stall_timeout.total_seconds()
        selector = _Selector(selectors.DefaultSelector())
        super().__init__(selector)
        selector.bind(self._on_select)
        # Checked after the base class has run, and the loop closed before
        # raising. A loop abandoned half built fails again in its finalizer,
        # which reads state only the base class sets.
        if stall_timeout <= timedelta(0):
            self.close()
            msg = f"stall_timeout must be positive, got {stall_timeout}"
            raise ValueError(msg)

    def time(self) -> float:
        """The virtual clock, in seconds since the loop was created."""
        return self._now

    def call_later_real(self, delay: float, callback: Callable[[], None]) -> RealTimer:
        """Run a callback on this loop after a delay in real time.

        Virtual time does not have to move for this to fire, which is what a
        test's own deadlines need: a probe's wait has to end even when nothing
        advances the clock.

        Args:
            delay: Real seconds from now.
            callback: What to run. It runs on the loop, like any callback.

        Returns:
            A handle that can cancel the callback.
        """
        timer = RealTimer(callback)
        when = time.monotonic() + max(delay, 0.0)
        heapq.heappush(self._real, (when, next(self._order), timer))
        return timer

    async def advance(self, seconds: float) -> None:
        """Move the virtual clock forward, running everything due on the way.

        Callbacks run in the order they fall due, each at its own time, so a
        timer that schedules another inside the window sees that one fire too.
        The call returns once the clock has reached its target and the loop
        has nothing left to run there. By then every message those timers sent
        has been handled.

        Args:
            seconds: How far to move. Zero moves nothing and only lets the
                loop settle.

        Raises:
            ValueError: If `seconds` is negative. Time does not go back.
            RuntimeError: If another `advance` on this loop has not returned.
        """
        self._check_advance(seconds)
        await self._move_clock(self._now + seconds, until=None)

    async def advance_until(self, awaitable: Awaitable[T], limit: float) -> T:
        """Move the virtual clock forward until something finishes.

        The clock moves the way `advance` moves it, one due callback at a
        time, and stops as soon as the awaitable is done. This is how a test
        waits for something that only the passing of time can finish, such
        as an `ask` that is meant to time out, or a shutdown that has to wait
        out its deadline.

        Args:
            awaitable: What to wait for.
            limit: The most virtual time to let pass, in seconds.

        Returns:
            The awaitable's result.

        Raises:
            TimeoutError: If `limit` passed first. The awaitable is cancelled.
            ValueError: If `limit` is negative.
            RuntimeError: If another advance on this loop has not returned.
        """
        self._check_advance(limit)
        task = asyncio.ensure_future(awaitable)
        try:
            await self._move_clock(self._now + limit, until=task)
        except BaseException:
            task.cancel()
            raise
        if task.done():
            return task.result()
        task.cancel()
        # Waited for, so the cancelled task has unwound and is not left
        # behind for a leak check to find.
        with contextlib.suppress(asyncio.CancelledError):
            await task
        msg = f"not finished within {limit:g}s of virtual time"
        raise TimeoutError(msg)

    def _check_advance(self, seconds: float) -> None:
        if seconds < 0:
            msg = f"cannot advance by a negative amount, got {seconds}s"
            raise ValueError(msg)
        if self._arrived is not None:
            msg = "an advance is already in progress on this loop"
            raise RuntimeError(msg)

    async def _move_clock(
        self, target: float, *, until: asyncio.Future[Any] | None
    ) -> None:
        self._target = target
        self._until = until
        self._arrived = self.create_future()
        try:
            await self._arrived
        finally:
            self._target = None
            self._until = None
            self._arrived = None

    def _on_select(
        self, selector: selectors.BaseSelector, timeout: float | None
    ) -> _SelectResult:
        """Decide what an idle loop does, then poll for I/O.

        The event loop passes a timeout of zero when it has callbacks ready,
        `None` when it has nothing scheduled at all, and otherwise the time
        until its next timer. Anything but zero means the loop is idle: every
        consequence of the last step has run.
        """
        if timeout == 0:
            events = selector.select(0)
        elif self._target is not None:
            self._step_towards(self._target, timeout)
            events = selector.select(0)
        else:
            events = self._wait_in_real_time(selector)
        self._fire_real_timers()
        return events

    def _step_towards(self, target: float, timeout: float | None) -> None:
        """Take one step of an advance, from an idle loop."""
        if self._until is not None and self._until.done():
            # Checked from an idle loop, so whatever the awaitable's result
            # set off has run too.
            self._arrive()
        elif timeout is not None and self._now + timeout <= target:
            # Straight to the next timer. The loop fires it after this select
            # returns, then runs whatever that leads to, and comes back idle.
            self._now += timeout
        elif self._now < target:
            # Nothing else falls due before the target. Moving there is its
            # own step, so that a timer due exactly at the target still fires
            # before the advance is reported done.
            self._now = target
        elif timeout is None or timeout > _RESOLUTION:
            self._arrive()

    def _arrive(self) -> None:
        arrived = self._arrived
        if arrived is not None and not arrived.done():
            arrived.set_result(None)

    def _wait_in_real_time(self, selector: selectors.BaseSelector) -> _SelectResult:
        """Block on I/O until the next real deadline, or give up on a stall."""
        deadline = self._next_real_deadline()
        if deadline is not None:
            return selector.select(max(deadline - time.monotonic(), 0.0))
        events = selector.select(self._stall)
        if not events:
            msg = (
                f"the event loop has been idle for {self._stall:g}s of real "
                "time while virtual time stood still, and nothing can wake "
                "it. Something is waiting for a timer that only "
                "ManualTime.advance can reach."
            )
            raise TimeStalledError(msg)
        return events

    def _next_real_deadline(self) -> float | None:
        while self._real and self._real[0][2].cancelled:
            heapq.heappop(self._real)
        return self._real[0][0] if self._real else None

    def _fire_real_timers(self) -> None:
        now = time.monotonic()
        while self._real and self._real[0][0] <= now:
            _, _, timer = heapq.heappop(self._real)
            if not timer.cancelled:
                self.call_soon(timer._run)


class ManualTime:
    """The handle a test moves virtual time with."""

    __slots__ = ("_loop",)

    def __init__(self, loop: ManualTimeLoop) -> None:
        """Wrap a manual-time loop.

        Args:
            loop: The loop whose clock this moves.
        """
        self._loop = loop

    @classmethod
    def of_running_loop(cls) -> "ManualTime":
        """The handle for the loop the caller is running on.

        Returns:
            A handle for the running loop.

        Raises:
            RuntimeError: If the running loop is not a
                [ManualTimeLoop][tapio.testkit.manual_time.ManualTimeLoop],
                which means the test runner was not told to use one.
        """
        loop = asyncio.get_running_loop()
        if not isinstance(loop, ManualTimeLoop):
            msg = (
                f"manual time needs the test to run on a ManualTimeLoop, but "
                f"it runs on {type(loop).__name__}. With pytest-asyncio 1.4 or "
                "later, return {'manual_time': ManualTimeLoop} from a "
                "pytest_asyncio_loop_factories hook for this test."
            )
            raise RuntimeError(msg)
        return cls(loop)

    @property
    def elapsed(self) -> timedelta:
        """How much virtual time has passed since the loop was created."""
        return timedelta(seconds=self._loop.time())

    async def advance(self, by: timedelta) -> None:
        """Let virtual time pass, and everything due in it happen.

        Args:
            by: How much time passes.

        Raises:
            ValueError: If `by` is negative.
            RuntimeError: If another `advance` has not returned yet.
        """
        await self._loop.advance(by.total_seconds())

    async def advance_until(self, awaitable: Awaitable[T], *, limit: timedelta) -> T:
        """Let virtual time pass until something finishes.

        ```python
        with pytest.raises(AskTimeoutError):
            await manual_time.advance_until(
                ref.ask(make, expect=Reply), limit=timedelta(minutes=1)
            )
        ```

        Args:
            awaitable: What to wait for.
            limit: The most virtual time to let pass.

        Returns:
            The awaitable's result.

        Raises:
            TimeoutError: If `limit` passed first. The awaitable is cancelled.
            ValueError: If `limit` is negative.
            RuntimeError: If another advance has not returned yet.
        """
        return await self._loop.advance_until(awaitable, limit.total_seconds())

    def __repr__(self) -> str:
        """Render the virtual time elapsed so far."""
        return f"ManualTime(elapsed={self.elapsed})"


async def within_real_time(awaitable: Awaitable[T], timeout: timedelta) -> T:  # noqa: ASYNC109 - the deadline is the point
    """Await something against a real-time deadline.

    On an ordinary loop this is `asyncio.wait_for`. On a manual-time loop the
    deadline is kept in real time, so it passes even while virtual time stands
    still. This is how a probe's waits stay bounded under manual time.

    Args:
        awaitable: What to wait for.
        timeout: How long to wait for it, in real time.

    Returns:
        Its result.

    Raises:
        TimeoutError: If the deadline passed first.
    """
    seconds = timeout.total_seconds()
    loop = asyncio.get_running_loop()
    if not isinstance(loop, ManualTimeLoop):
        return await asyncio.wait_for(awaitable, seconds)
    inner = asyncio.ensure_future(awaitable)
    expired = False

    def expire() -> None:
        nonlocal expired
        expired = True
        inner.cancel()

    timer = loop.call_later_real(seconds, expire)
    try:
        return await inner
    except asyncio.CancelledError:
        current = asyncio.current_task()
        # A cancellation of the caller is passed on as it is. Only the one
        # this function caused becomes a timeout.
        if expired and (current is None or not current.cancelling()):
            raise TimeoutError from None
        raise
    finally:
        timer.cancel()


async def terminate_system(system: ActorSystem) -> None:
    """Terminate a system, letting its deadlines pass if time is manual.

    On an ordinary loop this is `system.terminate()`. On a manual-time loop,
    an actor still in a handler holds shutdown until a deadline passes, and a
    deadline passes only when something moves the clock. A teardown is a
    place where that is safe: the test is over, and nothing it asserted
    depends on how long the shutdown takes. The fixtures use this for that
    reason.

    Args:
        system: The system to terminate.

    Raises:
        TimeoutError: If, on manual time, the shutdown did not finish within
            the system's shutdown timeout plus a margin.
    """
    loop = asyncio.get_running_loop()
    if not isinstance(loop, ManualTimeLoop):
        await system.terminate()
        return
    limit = system.settings.shutdown_timeout + _TEARDOWN_MARGIN
    await loop.advance_until(system.terminate(), limit.total_seconds())
