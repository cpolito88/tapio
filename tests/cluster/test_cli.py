"""The tapio-cluster command, run against a live management endpoint.

The command speaks blocking HTTP, so each invocation runs in a worker thread
while the system's loop keeps answering. What is checked is the operator's
experience: the exit status, what was printed, and that a down asked for on the
command line actually moves the member.
"""

import asyncio
import json
import ssl
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest
from typer.testing import CliRunner, Result

from tapio.cluster.cli import _print_status, _ssl_context, _Target, app
from tapio.testkit import IsolatedManagementSettings, assert_no_leaked_tasks
from tests.cluster.conftest import Node, cluster_of, seeds_of, tls_managed
from tests.conftest import TlsCerts
from tests.failures import eventually

MANAGED = IsolatedManagementSettings(bind_port=0)

runner = CliRunner()


def _port(node: Node) -> str:
    """The management port a node bound, as the string the CLI takes."""
    address = node.cluster.management_address
    assert address is not None
    return address.rsplit(":", 1)[1]


async def _joined(nodes: tuple[Node, ...]) -> None:
    """Join every node to one cluster and wait for it to be Up."""
    seeds = seeds_of(nodes)
    await asyncio.gather(*(node.cluster.join_seed_nodes(seeds) for node in nodes))


async def _run(*args: str) -> Result:
    """Run the command in a thread, so its blocking client does not stall the loop."""
    # Through a lambda: `to_thread` takes a plain callable, and a bound
    # method of an overloaded signature does not match one.
    return await asyncio.to_thread(lambda: runner.invoke(app, list(args)))


async def test_status_prints_the_members():
    with assert_no_leaked_tasks():
        async with cluster_of(1, management=MANAGED) as nodes:
            await _joined(nodes)

            result = await _run("--port", _port(nodes[0]), "status")

            assert result.exit_code == 0
            assert nodes[0].address in result.stdout
            assert "up" in result.stdout


def test_status_table_tolerates_a_member_missing_fields(capsys):
    # A member record without address or status prints a placeholder rather
    # than raising a KeyError and dumping a traceback at the operator. The
    # payload is another node's answer, so a version skew must still leave a
    # readable table.
    _print_status(
        {
            "address": "tapio://a@127.0.0.1:2551",
            "leader": None,
            "converged": False,
            "members": [{"roles": ["web"]}],
        }
    )

    out = capsys.readouterr().out
    assert "?" in out


async def test_down_from_the_command_line_moves_the_member():
    with assert_no_leaked_tasks():
        async with cluster_of(2, management=MANAGED) as nodes:
            await _joined(nodes)
            first, second = nodes

            result = await _run("--port", _port(first), "down", second.address)

            assert result.exit_code == 0
            assert "accepted" in result.stdout
            await eventually(
                lambda: (
                    second.address not in [m.address for m in first.cluster.members]
                ),
                within=5.0,
            )


async def test_a_node_that_cannot_be_reached_exits_two():
    with assert_no_leaked_tasks():
        # Nothing is listening on this port, so the connection is refused.
        result = await _run("--port", "1", "status")

    assert result.exit_code == 2
    assert "could not reach" in result.stderr


async def test_a_refused_request_exits_one():
    with assert_no_leaked_tasks():
        async with cluster_of(1, management=MANAGED) as nodes:
            await _joined(nodes)

            result = await _run(
                "--port", _port(nodes[0]), "down", "tapio://node9@127.0.0.1:1"
            )

    assert result.exit_code == 1
    assert "error" in result.stderr


async def test_status_over_mutual_tls(mutual_tls_certs: TlsCerts):
    with assert_no_leaked_tasks():
        async with cluster_of(1, management=tls_managed(mutual_tls_certs)) as nodes:
            await _joined(nodes)

            result = await _run(
                "--port",
                _port(nodes[0]),
                "--cafile",
                mutual_tls_certs.ca,
                "--client-cert",
                mutual_tls_certs.client_cert,
                "--client-key",
                mutual_tls_certs.client_key,
                "status",
            )

            assert result.exit_code == 0
            assert nodes[0].address in result.stdout


async def test_mutual_tls_refuses_a_client_with_no_certificate(
    mutual_tls_certs: TlsCerts,
):
    with assert_no_leaked_tasks():
        async with cluster_of(1, management=tls_managed(mutual_tls_certs)) as nodes:
            await _joined(nodes)

            # Trusts the server, but presents no client certificate, so the
            # server refuses the handshake and the node cannot be reached.
            result = await _run(
                "--port", _port(nodes[0]), "--cafile", mutual_tls_certs.ca, "status"
            )

    assert result.exit_code == 2
    assert "could not reach" in result.stderr


def test_the_command_requires_tls_1_2_whatever_the_python_build(
    mutual_tls_certs: TlsCerts,
):
    # `ssl.create_default_context` leaves the floor to the build. On some it is
    # whatever OpenSSL still supports, so the command pins it as the node does.
    target = _Target(
        host="127.0.0.1",
        port=1,
        token=None,
        as_json=False,
        use_tls=True,
        cafile=mutual_tls_certs.ca,
        client_cert=None,
        client_key=None,
    )

    assert _ssl_context(target).minimum_version is ssl.TLSVersion.TLSv1_2


@pytest.mark.parametrize(
    ("args", "said"),
    [
        (["--cafile", "/nope/ca.pem"], "/nope/ca.pem"),
        (["--client-cert", "/nope/c.pem"], "/nope/c.pem"),
        (["--client-cert", "/nope/c.pem", "--client-key", "/nope/k"], "/nope/k"),
        (["--client-key", "/nope/k"], "--client-key needs --client-cert"),
        (["--tls", "--client-key", "/nope/k"], "--client-key needs --client-cert"),
        (["--host", "bad..host"], "could not reach bad..host"),
        (["--host", "bad host"], "could not reach bad host"),
        (["--token", "abc\n"], "the token holds a line break"),
    ],
)
def test_a_wrong_option_is_one_line_and_exits_two(args: list[str], said: str):
    result = runner.invoke(app, [*args, "status"])

    assert result.exit_code == 2
    assert said in result.stderr
    assert len(result.stderr.splitlines()) == 1


def test_a_token_that_cannot_be_sent_is_not_printed():
    result = runner.invoke(app, ["--token", "s3cret\n", "status"])

    assert "s3cret" not in result.output


def test_an_unexpected_error_does_not_print_local_variables():
    # Set here and not left to typer, whose default was True before 0.23.
    assert app.pretty_exceptions_show_locals is False


def test_a_port_out_of_range_is_refused():
    # Some platforms wrap it around and would dial another port.
    result = runner.invoke(app, ["--port", "99999", "status"])

    assert result.exit_code == 2
    assert "could not reach" not in result.stderr


@contextmanager
def _web_server(code: int, body: bytes) -> Iterator[str]:
    """A server that is not a tapio node, and gives every request one answer."""

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            self.rfile.read(int(self.headers.get("Content-Length", 0)))
            self.send_response(code)
            self.end_headers()
            self.wfile.write(body)

        do_POST = do_GET  # noqa: N815 - the name http.server looks up

        def log_message(self, *args: object) -> None:
            """Say nothing."""

    with HTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            yield str(server.server_port)
        finally:
            server.shutdown()
            thread.join()


@pytest.mark.parametrize("command", [["status"], ["down", "tapio://a@127.0.0.1:1"]])
@pytest.mark.parametrize(
    ("code", "body"),
    [
        (200, b"<html>grafana</html>"),
        (200, b"{}"),
        (200, b"[]"),
        (200, b""),
        (202, b"{}"),
        (404, b"<html>not here</html>"),
        (502, b""),
    ],
)
def test_a_server_that_is_not_a_node_exits_two(
    command: list[str], code: int, body: bytes
):
    with _web_server(code, body) as port:
        result = runner.invoke(app, ["--port", port, *command])

    assert result.exit_code == 2
    assert f"answered with HTTP {code}" in result.stderr
    assert result.stdout == ""


async def test_a_token_that_is_not_ascii_is_accepted():
    token = "caffè€"
    management = IsolatedManagementSettings(
        bind_port=0,
        token=token,  # type: ignore[arg-type]
    )
    with assert_no_leaked_tasks():
        async with cluster_of(1, management=management) as nodes:
            await _joined(nodes)
            port = _port(nodes[0])

            right = await _run("--port", port, "--token", token, "--json", "status")
            wrong = await _run("--port", port, "--token", "caffe", "status")

            assert right.exit_code == 0
            assert json.loads(right.stdout)["address"] == nodes[0].address
            assert wrong.exit_code == 1
            assert "bearer token" in wrong.stderr
