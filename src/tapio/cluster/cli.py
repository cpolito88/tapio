"""The `tapio-cluster` command: read a cluster, and move a member.

An operator points this at the management port of any one node, and asks that
node what it believes or asks it to act. There are three things to ask:

```bash
tapio-cluster status
tapio-cluster leave tapio://orders@10.0.0.2:2551
tapio-cluster down  tapio://orders@10.0.0.3:2551
```

It speaks HTTP to [ManagementSettings][tapio.settings.ManagementSettings], or
HTTPS when the node is configured for TLS and the command is given `--tls` (or a
`--cafile` or `--client-cert`, which imply it). The only thing it needs at
runtime is a `typer` for its own argument parsing and the standard library for
the requests, and the same calls are a `curl` away for anyone who would rather
script them. That `typer` is the `cli` extra rather than a dependency of the
library, so this command needs `pip install 'tapio-py[cli]'` while embedding
the runtime does not. What it reports is one node's view, which is the truth once the
cluster has converged and that node's best guess until then, the same caveat
every gossip-based answer carries.

A leave or a down is answered the moment the node has been asked, not once the
member has gone: the decision travels as gossip, so the command prints that the
node accepted it and the next `status` shows it taking effect.

The exit code is `0` when the node did what was asked, `1` when the node
refused, and `2` when no node answered: a wrong option, a port nobody listens
on, or a server that is not a tapio management port.
"""

import http.client
import json
import ssl
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Annotated, Any, NoReturn

try:
    import typer
except ModuleNotFoundError as error:  # pragma: no cover - depends on the install
    # The script stays registered without the extra, so this is what an
    # operator meets rather than "command not found", which says nothing about
    # why or what to do next.
    _MISSING = (
        "tapio-cluster needs the CLI extra, which is not installed. "
        "Install it with: pip install 'tapio-py[cli]'"
    )
    raise SystemExit(_MISSING) from error

__all__ = ["app"]

_DEFAULT_HOST = "127.0.0.1"
_DEFAULT_PORT = 25530

app = typer.Typer(
    name="tapio-cluster",
    help="Read a tapio cluster and move a member through its management port.",
    add_completion=False,
    no_args_is_help=True,
    # Typer before 0.23 prints local variables in the traceback of an unexpected
    # error, and the token is one of them.
    pretty_exceptions_show_locals=False,
)


@dataclass(frozen=True, slots=True)
class _Target:
    """Which node to reach, and how to talk to it.

    Built once from the global options and carried on the Typer context, so
    each command reads the same connection details rather than repeating them.
    """

    host: str
    port: int
    token: str | None
    as_json: bool
    use_tls: bool
    cafile: str | None
    client_cert: str | None
    client_key: str | None


@app.callback()
def _configure(
    ctx: typer.Context,
    host: Annotated[
        str, typer.Option(help="The management host to reach.")
    ] = _DEFAULT_HOST,
    port: Annotated[
        int, typer.Option(min=1, max=65535, help="The management port to reach.")
    ] = _DEFAULT_PORT,
    token: Annotated[
        str | None,
        typer.Option(help="The bearer token to present, if the node requires one."),
    ] = None,
    as_json: Annotated[
        bool,
        typer.Option(
            "--json", help="Print the node's raw JSON answer rather than a table."
        ),
    ] = False,
    tls: Annotated[
        bool,
        typer.Option("--tls", help="Reach the node over HTTPS."),
    ] = False,
    cafile: Annotated[
        str | None,
        typer.Option(
            help="Verify the node's certificate against this CA. Implies TLS."
        ),
    ] = None,
    client_cert: Annotated[
        str | None,
        typer.Option(
            help="Present this client certificate for mutual TLS. Implies TLS."
        ),
    ] = None,
    client_key: Annotated[
        str | None,
        typer.Option(
            help="The client certificate's private key, if it is separate. "
            "Needs --client-cert."
        ),
    ] = None,
) -> None:
    """Read a tapio cluster and move a member through its management port."""
    if client_key is not None and client_cert is None:
        # A key alone cannot be presented, and it would not turn TLS on. The
        # token would then cross the network in plaintext.
        _give_up("--client-key needs --client-cert, the certificate it belongs to")
    ctx.obj = _Target(
        host=host,
        port=port,
        token=token,
        as_json=as_json,
        # Naming a CA or a client certificate is asking for TLS as much as the
        # flag is, so either turns it on rather than being silently ignored
        # without it.
        use_tls=tls or cafile is not None or client_cert is not None,
        cafile=cafile,
        client_cert=client_cert,
        client_key=client_key,
    )


@app.command()
def status(ctx: typer.Context) -> None:
    """Show the members, the leader, and reachability."""
    target: _Target = ctx.obj
    payload = _request(target, "GET", "/status", expected=(200, "members"))
    if target.as_json:
        typer.echo(json.dumps(payload, indent=2))
    else:
        _print_status(payload)


@app.command()
def leave(
    ctx: typer.Context,
    address: Annotated[str, typer.Argument(help="The member's canonical address.")],
) -> None:
    """Ask a member to leave the cluster gracefully."""
    _move(ctx.obj, "leave", address)


@app.command()
def down(
    ctx: typer.Context,
    address: Annotated[str, typer.Argument(help="The member's canonical address.")],
) -> None:
    """Down a member an operator judges gone."""
    _move(ctx.obj, "down", address)


def _move(target: _Target, action: str, address: str) -> None:
    """Ask the node to let a member leave or to down one, and report the answer."""
    payload = _request(
        target,
        "POST",
        f"/{action}",
        {"address": address},
        expected=(202, "accepted"),
    )
    if target.as_json:
        typer.echo(json.dumps(payload, indent=2))
    else:
        typer.echo(f"{target.host}:{target.port} accepted: {action} {address}")


def _request(
    target: _Target,
    method: str,
    path: str,
    body: Mapping[str, Any] | None = None,
    *,
    expected: tuple[int, str],
) -> dict[str, Any]:
    """Make one request to the management port, or exit if it was not done.

    A node that refused is a different failure from no node answering at all,
    and a script has to be able to tell them apart. So a refusal exits `1` and
    everything else exits `2`.

    Args:
        target: Which node to reach, and how.
        method: The HTTP method.
        path: The path to request.
        body: The JSON body to send, or `None` for a request with no body.
        expected: The status code of a success, and a field its answer always
            has. The field is what tells a node from another web server that
            answers with the same code.

    Returns:
        The parsed JSON answer.

    Raises:
        typer.Exit: With code `1` if the node refused, and with code `2` if no
            node could be asked.
    """
    where = f"{target.host}:{target.port}"
    headers = {"Content-Type": "application/json"}
    encoded = json.dumps(body).encode("utf-8") if body is not None else None
    context = _ssl_context(target) if target.use_tls else None
    connection: http.client.HTTPConnection | None = None
    try:
        # The constructors are in here because they check the host.
        if context is not None:
            connection = http.client.HTTPSConnection(
                target.host, target.port, timeout=10, context=context
            )
        else:
            connection = http.client.HTTPConnection(
                target.host, target.port, timeout=10
            )
        connection.request(
            method, path, body=encoded, headers=headers | _authorization(target)
        )
        response = connection.getresponse()
        raw = response.read()
        code = response.status
    except (OSError, ValueError, http.client.HTTPException) as error:
        # `ValueError` covers a host that is not a possible name.
        _give_up(f"could not reach {where}: {error}")
    finally:
        if connection is not None:
            connection.close()
    try:
        answer = json.loads(raw)
    except ValueError:
        answer = None
    success, field = expected
    if isinstance(answer, dict):
        if code == success and field in answer:
            return answer
        if code != success and "error" in answer:
            typer.echo(f"error: {answer['error']}", err=True)
            raise typer.Exit(1)
    _give_up(
        f"{where} answered with HTTP {code}, but not as a tapio management port does"
    )


def _authorization(target: _Target) -> dict[str, bytes]:
    """Build the header that presents the token, if there is one.

    Encoded as UTF-8, which is what the node compares it with. The HTTP client
    would encode a string as latin-1, so a token such as `caffè` would never
    match.

    Args:
        target: The connection details, for the token.

    Returns:
        The header, or nothing when there is no token.
    """
    if not target.token:
        return {}
    if any(ord(character) < 32 or ord(character) == 127 for character in target.token):
        # Refused here and not by the HTTP client, whose error quotes the
        # whole header and would print the token.
        _give_up(
            "the token holds a line break or another control character, "
            "which a header cannot carry"
        )
    # `surrogateescape` gives back the bytes of an argument that was not UTF-8.
    token = target.token.encode("utf-8", "surrogateescape")
    return {"Authorization": b"Bearer " + token}


def _ssl_context(target: _Target) -> ssl.SSLContext:
    """Build the TLS context the client dials the node with.

    Verifies the node's certificate, against a named CA when one is given and
    against the system trust store otherwise, and presents a client certificate
    when one is named, which is what a node configured for mutual TLS asks for.

    Args:
        target: The connection details, for the CA and client certificate.

    Returns:
        A client context. Hostname checking is left on, so a certificate that
        does not name the host reached is refused rather than trusted.

    Raises:
        typer.Exit: With code `2`, if a file cannot be loaded.
    """
    try:
        context = ssl.create_default_context(
            ssl.Purpose.SERVER_AUTH, cafile=target.cafile
        )
    except (OSError, ValueError) as error:
        # The error does not name the file, so the message has to.
        _give_up(f"could not load the CA file {target.cafile}: {error}")
    # Pinned rather than left to the Python build's default, which on some
    # builds is whatever OpenSSL still supports. The node pins the same floor.
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    if target.client_cert is not None:
        try:
            context.load_cert_chain(target.client_cert, target.client_key)
        except (OSError, ValueError) as error:
            files = target.client_cert
            if target.client_key is not None:
                files += f" with the key {target.client_key}"
            _give_up(f"could not load the client certificate {files}: {error}")
    return context


def _give_up(reason: str) -> NoReturn:
    """Say in one line why no node was asked, and exit.

    Args:
        reason: What went wrong.

    Raises:
        typer.Exit: With code `2`, always.
    """
    typer.echo(reason, err=True)
    raise typer.Exit(2)


def _print_status(payload: Mapping[str, Any]) -> None:
    """Print a node's view as a short table an operator can read at a glance."""
    leader = payload.get("leader") or "(none)"
    converged = "yes" if payload.get("converged") else "no"
    typer.echo(f"node:      {payload.get('address')}")
    typer.echo(f"leader:    {leader}")
    typer.echo(f"converged: {converged}")
    members = payload.get("members", ())
    if not members:
        typer.echo("members:   (none)")
        return
    # Every field is read with `.get`, so a member record missing one prints a
    # placeholder rather than crashing the whole table with a traceback. The
    # payload comes from a node of the same project, but a version skew or a
    # partial answer should still leave an operator with a readable table.
    addresses = [str(member.get("address", "?")) for member in members]
    width = max(max(len(address) for address in addresses), len("ADDRESS"))
    typer.echo(f"\n{'ADDRESS':<{width}}  {'STATUS':<8}  {'REACH':<11}  ROLES")
    for member, address in zip(members, addresses, strict=True):
        status = str(member.get("status", "?"))
        reach = "reachable" if member.get("reachable", True) else "unreachable"
        roles = ", ".join(member.get("roles", ())) or "-"
        typer.echo(f"{address:<{width}}  {status:<8}  {reach:<11}  {roles}")


if __name__ == "__main__":  # pragma: no cover - exercised as a console script
    app()
