"""Settings that could only fail later are refused where they are written."""

from datetime import timedelta
from typing import Any

import pytest
from pydantic import SecretStr, ValidationError

from tapio import ActorSystem, Behavior, Behaviors, Message, register_message
from tapio.remote.address import format_ref
from tapio.settings import ClusterSettings, RemoteSettings, TLSSettings
from tapio.testkit import (
    IsolatedRemoteSettings,
    IsolatedTapioSettings,
    assert_no_leaked_tasks,
)
from tests.failures import eventually


@register_message()
class Hello(Message):
    """What crosses the link opened under the smallest limits."""


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("blocking_pool_size", 0),
        ("default_mailbox_capacity", 0),
        ("dead_letter_log_first", -1),
        ("ask_timeout", timedelta(0)),
        ("shutdown_timeout", timedelta(seconds=-1)),
        ("dead_letter_summary_interval", timedelta(0)),
    ],
)
def test_a_value_no_system_could_run_with_is_refused(field: str, value: Any):
    with pytest.raises(ValidationError, match=field):
        IsolatedTapioSettings(**{field: value})


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("max_frame_bytes", 1023),
        ("outbound_capacity", 0),
        ("handshake_timeout", timedelta(0)),
        ("heartbeat_interval", timedelta(0)),
        ("heartbeat_interval", timedelta(seconds=-1)),
        ("unreachable_after", timedelta(0)),
    ],
)
def test_a_value_no_link_could_run_with_is_refused(field: str, value: Any):
    with pytest.raises(ValidationError) as refused:
        IsolatedRemoteSettings(**{field: value})

    # The field itself, not the rule that compares two of them.
    assert [error["loc"] for error in refused.value.errors()] == [(field,)]


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("gossip_interval", timedelta(0)),
        ("join_retry_interval", timedelta(0)),
        ("heartbeat_interval", timedelta(0)),
        ("unreachable_after", timedelta(0)),
        ("receptionist_sync_interval", timedelta(0)),
        ("join_timeout", timedelta(0)),
        ("leave_timeout", timedelta(0)),
        ("seed_form_after", timedelta(seconds=-1)),
        ("phi_acceptable_pause", timedelta(seconds=-1)),
        ("down_after", timedelta(seconds=-1)),
    ],
)
def test_a_value_no_cluster_could_run_with_is_refused(field: str, value: Any):
    with pytest.raises(ValidationError, match=field):
        ClusterSettings(**{field: value})


def test_a_cluster_may_be_told_not_to_wait():
    settings = ClusterSettings(
        seed_form_after=timedelta(0),
        phi_acceptable_pause=timedelta(0),
        down_after=timedelta(0),
    )

    assert settings.seed_form_after == timedelta(0)


async def test_the_smallest_frame_limit_still_opens_a_link():
    def settings() -> IsolatedTapioSettings:
        # The secret is part of the handshake, so it is at its longest here.
        return IsolatedTapioSettings(
            remote=IsolatedRemoteSettings(
                bind_port=0,
                max_frame_bytes=1024,
                outbound_capacity=1,
                secret=SecretStr("s" * 200),
            )
        )

    name = "a-system-with-a-long-name-" + "x" * 60
    with assert_no_leaked_tasks():
        async with (
            ActorSystem(name, settings()) as one,
            ActorSystem(f"{name}-two", settings()) as two,
        ):
            heard: list[Hello] = []

            async def on_hello(hello: Hello) -> Behavior[Hello]:
                heard.append(hello)
                return Behaviors.same()

            ref = two.spawn(Behaviors.receive_message(on_hello, msg_type=Hello), "far")
            far = await one.resolve(format_ref(two.address, ref.path), expect=Hello)
            far.tell(Hello())

            await eventually(lambda: heard == [Hello()])


def test_the_smallest_sensible_values_are_accepted():
    settings = IsolatedTapioSettings(
        blocking_pool_size=1,
        default_mailbox_capacity=1,
        dead_letter_log_first=0,
        ask_timeout=timedelta(milliseconds=1),
    )

    assert settings.blocking_pool_size == 1
    assert settings.default_mailbox_capacity == 1
    assert settings.dead_letter_log_first == 0


def test_an_unbounded_mailbox_is_still_the_default():
    assert IsolatedTapioSettings().default_mailbox_capacity is None


@pytest.mark.parametrize("handshake", [timedelta(seconds=5), timedelta(seconds=10)])
def test_a_dial_allowed_as_long_as_the_silence_window_is_refused(
    handshake: timedelta,
):
    # The silence is counted from the association's creation, so a dial that
    # outlasts the window is judged as silence and quarantines the peer.
    with pytest.raises(ValidationError, match="must be shorter than unreachable_after"):
        IsolatedRemoteSettings(
            handshake_timeout=handshake, unreachable_after=timedelta(seconds=5)
        )


def test_the_default_remote_timings_satisfy_each_other():
    settings = IsolatedRemoteSettings()

    assert settings.handshake_timeout < settings.unreachable_after


@pytest.mark.parametrize("name", ["CERTFILE", "KEYFILE", "CAFILE", "CHECK_HOSTNAME"])
def test_a_tls_variable_nothing_reads_is_refused(
    monkeypatch: pytest.MonkeyPatch, name: str
):
    monkeypatch.setenv(f"TAPIO_REMOTE_TLS_{name}", "1")

    with pytest.raises(ValueError, match=f"TAPIO_REMOTE_TLS_{name} would be ignored"):
        RemoteSettings()


def test_tls_settings_passed_by_the_caller_use_the_variables(
    monkeypatch: pytest.MonkeyPatch,
):
    monkeypatch.setenv("TAPIO_REMOTE_TLS_CERTFILE", "node.pem")

    settings = RemoteSettings(tls=TLSSettings())  # type: ignore[call-arg]

    assert settings.tls is not None
    assert settings.tls.certfile == "node.pem"


def test_tls_settings_from_the_environment_use_the_variables(
    monkeypatch: pytest.MonkeyPatch,
):
    monkeypatch.setenv("TAPIO_REMOTE_TLS", "{}")
    monkeypatch.setenv("TAPIO_REMOTE_TLS_CERTFILE", "node.pem")

    settings = RemoteSettings()

    assert settings.tls is not None
    assert settings.tls.certfile == "node.pem"


def test_plaintext_can_be_asked_for_with_a_tls_variable_set(
    monkeypatch: pytest.MonkeyPatch,
):
    monkeypatch.setenv("TAPIO_REMOTE_TLS_CERTFILE", "node.pem")

    assert RemoteSettings(tls=None).tls is None


def test_a_variable_that_is_not_a_tls_setting_is_left_alone(
    monkeypatch: pytest.MonkeyPatch,
):
    # Kubernetes sets this one for a service named "tapio-remote-tls".
    monkeypatch.setenv("TAPIO_REMOTE_TLS_SERVICE_HOST", "10.0.0.1")

    assert RemoteSettings().tls is None


def test_isolated_settings_do_not_see_a_tls_variable(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("TAPIO_REMOTE_TLS_CERTFILE", "node.pem")

    assert IsolatedRemoteSettings().tls is None
