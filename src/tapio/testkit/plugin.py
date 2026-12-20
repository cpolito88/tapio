"""The pytest plugin: fixtures for tests that need a running system.

Installed with tapio and registered through the `pytest11` entry point, so
there is nothing to add to `conftest.py` and nothing to import. Ask for a
fixture by name and it is there.

```python
async def test_the_greeter(actor_system, make_probe):
    probe = make_probe(Greeted)
    greeter = actor_system.spawn(greeter_behavior(), "greeter")

    greeter.tell(Greet(whom="world", reply_to=probe.ref))

    await probe.expect_message(Greeted(whom="world"))
```

Every fixture here terminates what it started, and `actor_system` asserts on
the way out that the test left no task and no thread behind. That check is the
reason the fixtures exist at all: a system a test forgot to terminate keeps a
port and a thread pool, and the failure lands in whichever test runs next.

The fixtures are async, so the plugin needs an asyncio test runner.
`pytest-asyncio` in auto mode is what tapio's own suite uses.

`manual_time` needs one more thing: the test has to run on a
[ManualTimeLoop][tapio.testkit.manual_time.ManualTimeLoop], and only the test
runner can choose the loop. With pytest-asyncio 1.4 or later, one hook in
`conftest.py` does it, by handing [loop_factories][tapio.testkit.plugin.loop_factories]
the test:

```python
from tapio.testkit.plugin import loop_factories

def pytest_asyncio_loop_factories(config, item):
    return loop_factories(item)
```

The plugin does not implement that hook itself. pytest-asyncio takes the first
answer to it, so a hook in the plugin would decide the loop for every test in a
project that has its own.
"""

import asyncio
from collections.abc import AsyncIterator, Callable
from typing import Any

import pytest

from tapio.actor.system import ActorSystem
from tapio.message import Message
from tapio.settings import TapioSettings
from tapio.testkit.leaks import assert_no_leaked_tasks, assert_no_leaked_threads
from tapio.testkit.manual_time import ManualTime, ManualTimeLoop, terminate_system
from tapio.testkit.probe import TestProbe
from tapio.testkit.settings import IsolatedTapioSettings
from tapio.validation import MessageType

__all__ = [
    "actor_system",
    "loop_factories",
    "make_probe",
    "manual_time",
    "tapio_settings",
]

ProbeFactory = Callable[..., TestProbe[Any]]
"""Makes a probe in the test's system, given what it should accept."""

LoopFactory = Callable[[], asyncio.AbstractEventLoop]
"""Builds the event loop a test runs on."""


def loop_factories(item: pytest.Item) -> dict[str, LoopFactory]:
    """Choose the loop for one test, for a `pytest_asyncio_loop_factories` hook.

    A test that asks for `manual_time`, directly or through another fixture,
    runs on a [ManualTimeLoop][tapio.testkit.manual_time.ManualTimeLoop].
    Every other test runs on the loop `asyncio.new_event_loop` builds, which
    is the one it would have had without the hook.

    Args:
        item: The test being set up.

    Returns:
        A mapping with a single loop factory, so pytest-asyncio runs the test
        once.
    """
    if "manual_time" in getattr(item, "fixturenames", ()):
        return {"manual_time": ManualTimeLoop}
    return {"asyncio": asyncio.new_event_loop}


@pytest.fixture
def tapio_settings() -> TapioSettings:
    """Settings for the test's system, with the environment left out.

    Override this fixture to change them. `TAPIO_` variables are deliberately
    not read: a developer's environment should not be able to change what a
    test is asserting. Override with another
    [IsolatedTapioSettings][tapio.testkit.settings.IsolatedTapioSettings] to
    keep that true, since a plain `TapioSettings` reads the environment.

    Returns:
        The settings the `actor_system` fixture uses.
    """
    return IsolatedTapioSettings()


@pytest.fixture
async def actor_system(tapio_settings: TapioSettings) -> AsyncIterator[ActorSystem]:
    """A running system, terminated however the test ends.

    Args:
        tapio_settings: What to build it with. Override `tapio_settings` to
            change them, including switching remoting on.

    Yields:
        The system.

    Raises:
        AssertionError: If the test leaves a task or a thread behind, which
            means something outlived the system it belonged to.
    """
    with assert_no_leaked_threads(), assert_no_leaked_tasks():
        system = ActorSystem("test", tapio_settings)
        try:
            yield system
        finally:
            await terminate_system(system)


@pytest.fixture
def make_probe(actor_system: ActorSystem) -> ProbeFactory:
    """Make probes in the test's system.

    ```python
    replies = make_probe(Greeted)
    named = make_probe(Greeted, name="replies")
    ```

    A factory rather than a probe, because a probe declares what it accepts
    and only the test knows that.

    Args:
        actor_system: The system the probes are spawned in.

    Returns:
        A callable taking the message type, and optionally a name and a
        mailbox configuration.
    """

    def make(msg_type: MessageType, **kwargs: Any) -> TestProbe[Message]:
        return TestProbe(actor_system, msg_type, **kwargs)

    return make


@pytest.fixture
async def manual_time() -> ManualTime:
    """The handle that moves the test's virtual clock.

    The test has to run on a
    [ManualTimeLoop][tapio.testkit.manual_time.ManualTimeLoop]; the module
    docstring shows the hook that arranges it.

    Returns:
        The handle for the loop the test runs on.

    Raises:
        RuntimeError: If the test runs on any other loop.
    """
    return ManualTime.of_running_loop()
