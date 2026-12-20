"""Test support: helpers for asserting things about a running system.

Four pieces, for four kinds of test.

[TestProbe][tapio.testkit.probe.TestProbe] is an actor in a real system whose
job is to be asserted about. Hand its ref to the code under test and expect
what arrives.

[BehaviorTestKit][tapio.testkit.behavior.BehaviorTestKit] runs one behavior
with no system at all, for testing the function a handler is: what it returns,
what it sends, what it spawns.

[ManualTime][tapio.testkit.manual_time.ManualTime] is for code that waits:
timers, ask deadlines and restart backoff. The test moves a virtual clock, and
everything due in that time happens before the call returns.

`two_nodes` and the leak assertions are for the runtime itself: two systems on
loopback with a network you can break, and the checks that a block of work
left no task and no thread behind.

The pytest fixtures in [plugin][tapio.testkit.plugin] are registered through
an entry point, so they need no import and no `conftest.py`.
"""

from typing import TYPE_CHECKING

from tapio.testkit.behavior import (
    BehaviorTestKit,
    DeadLettered,
    Effect,
    RecordingRef,
    SpawnedChild,
    Watched,
    deprecated_spawned,
)
from tapio.testkit.leaks import assert_no_leaked_tasks, assert_no_leaked_threads
from tapio.testkit.manual_time import (
    ManualTime,
    ManualTimeLoop,
    TimeStalledError,
    terminate_system,
)
from tapio.testkit.probe import DEFAULT_TIMEOUT, NO_MESSAGE_WINDOW, TestProbe
from tapio.testkit.remote import (
    LinkFaults,
    TwoNodes,
    drop_links,
    link_faults,
    two_nodes,
)
from tapio.testkit.settings import (
    IsolatedClusterSettings,
    IsolatedManagementSettings,
    IsolatedRemoteSettings,
    IsolatedTapioSettings,
    IsolatedTLSSettings,
)

__all__ = [
    "DEFAULT_TIMEOUT",
    "NO_MESSAGE_WINDOW",
    "BehaviorTestKit",
    "DeadLettered",
    "Effect",
    "IsolatedClusterSettings",
    "IsolatedManagementSettings",
    "IsolatedRemoteSettings",
    "IsolatedTLSSettings",
    "IsolatedTapioSettings",
    "LinkFaults",
    "ManualTime",
    "ManualTimeLoop",
    "RecordingRef",
    "SpawnedChild",
    "TestProbe",
    "TimeStalledError",
    "TwoNodes",
    "Watched",
    "assert_no_leaked_tasks",
    "assert_no_leaked_threads",
    "drop_links",
    "link_faults",
    "terminate_system",
    "two_nodes",
]


if TYPE_CHECKING:
    from tapio.testkit.behavior import Spawned as Spawned
else:

    def __getattr__(name: str) -> object:
        """Serve the old name of `SpawnedChild`, with a deprecation warning."""
        return deprecated_spawned(name, __name__)
