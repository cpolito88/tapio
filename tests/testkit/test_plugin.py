"""The fixtures the plugin ships, used the way somebody else's project would.

Nothing here imports them. They arrive through the `pytest11` entry point, so
this file is also the test that the entry point is wired up.
"""

import asyncio
from datetime import timedelta

import pytest

from tapio import Behavior, Behaviors, Message
from tapio.actor import ActorRef, ActorSystem
from tapio.settings import TapioSettings
from tapio.testkit import (
    IsolatedClusterSettings,
    IsolatedRemoteSettings,
    IsolatedTapioSettings,
    ManualTime,
)


class Greeted(Message):
    """What the greeter answers."""

    whom: str


class Greet(Message):
    """A request, carrying where the answer goes."""

    whom: str
    reply_to: ActorRef[Greeted]


def greeter() -> Behavior[Greet]:
    """An actor that answers on the ref it was given."""

    async def on_greet(message: Greet) -> Behavior[Greet]:
        message.reply_to.tell(Greeted(whom=message.whom))
        return Behaviors.same()

    return Behaviors.receive_message(on_greet, msg_type=Greet)


async def test_the_fixtures_arrive_with_no_conftest(actor_system, make_probe):
    probe = make_probe(Greeted)
    hello = actor_system.spawn(greeter(), "greeter")

    hello.tell(Greet(whom="world", reply_to=probe.ref))

    await probe.expect_message(Greeted(whom="world"))


async def test_the_system_fixture_tears_down_on_manual_time(
    manual_time: ManualTime, actor_system: ActorSystem
):
    # The actor is still in its handler when the test ends, so shutdown has to
    # wait out its deadline. On manual time the fixture moves the clock for
    # that. Without it the loop stalls in teardown.
    entered = asyncio.Event()

    async def wedge(message: Greeted) -> Behavior[Greeted]:
        entered.set()
        await asyncio.sleep(3600)
        return Behaviors.same()

    actor_system.spawn(Behaviors.receive_message(wedge), "wedged").tell(
        Greeted(whom="anyone")
    )
    await entered.wait()


async def test_the_system_fixture_is_running_and_named(actor_system: ActorSystem):
    assert actor_system.name == "test"
    assert not actor_system.is_terminating


def test_the_settings_fixture_ignores_the_environment(request: pytest.FixtureRequest):
    # The variable has to be set before the settings are built, so the fixture
    # is resolved inside the patched environment rather than taken as an
    # argument. Asking for it as an argument builds it first and patches after,
    # which is what the previous version of this test did: it passed whether or
    # not the environment was read, and that is why it never caught the fixture
    # reading it.
    with pytest.MonkeyPatch.context() as env:
        env.setenv("TAPIO_VALIDATE_ON_TELL", "false")
        env.setenv("TAPIO_ASK_TIMEOUT", "PT1S")
        settings: TapioSettings = request.getfixturevalue("tapio_settings")

    assert settings.validate_on_tell is True
    assert settings.ask_timeout == timedelta(seconds=5)


@pytest.mark.parametrize(
    ("cls", "variable", "value", "field"),
    [
        (IsolatedTapioSettings, "TAPIO_ASK_TIMEOUT", "PT1S", "ask_timeout"),
        (IsolatedRemoteSettings, "TAPIO_REMOTE_BIND_HOST", "0.0.0.0", "bind_host"),
        (
            IsolatedClusterSettings,
            "TAPIO_CLUSTER_GOSSIP_INTERVAL",
            "PT9S",
            "gossip_interval",
        ),
    ],
)
def test_isolated_settings_read_no_environment(
    cls, variable, value, field, monkeypatch: pytest.MonkeyPatch
):
    # One per prefix. A nested model is built by whoever passes it, so
    # TAPIO_REMOTE_ and TAPIO_CLUSTER_ reach their settings as readily as
    # TAPIO_ reaches the outer one, and each needs isolating in its own right.
    monkeypatch.setenv(variable, value)

    assert getattr(cls(), field) == cls.model_fields[field].default


async def test_a_named_probe_takes_the_name(actor_system, make_probe):
    probe = make_probe(Greeted, name="replies")

    assert probe.path.name == "replies"


def test_the_plugin_is_registered(pytestconfig: pytest.Config):
    assert pytestconfig.pluginmanager.hasplugin("tapio")
