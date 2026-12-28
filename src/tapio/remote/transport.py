"""The link: length-framed JSON over a TCP stream, with optional TLS.

A link carries two kinds of frame over the same stream, and tells them apart
without parsing either. **Message frames** are what [tapio.remote.codec][]
writes, and they open with `{"v":`. **Link frames** are the transport's own,
the handshake, the heartbeat and the death watch, and they open with
`{"link":`. The reader can therefore pass a message frame straight on, and
only parses the frames meant for itself.

Death watch travels as link frames rather than as messages because it is the
runtime talking to itself. A watch is not addressed to an actor, carries no
user payload, and must work whether or not the two systems have registered any
message types in common.

Everything here is about bytes and sockets. What a frame means is
[tapio.remote.codec][]'s job, and who it reaches is
[tapio.remote.association][]'s.
"""

import asyncio
import contextlib
import ipaddress
import json
import socket
import ssl
from collections.abc import Callable
from types import TracebackType
from typing import Any, Final, Protocol, Self, TypeAlias

from pydantic import BaseModel

from tapio.errors import InsecureRemoteConfig, MessageDecodingError
from tapio.remote.codec import LENGTH_PREFIX, frame_length
from tapio.settings import RemoteSettings, TLSSettings

__all__ = [
    "CLOSE_GRACE",
    "HANDSHAKE_FRAME_BYTES",
    "LINK_PREFIX",
    "MINIMUM_TLS_VERSION",
    "BindSettings",
    "FrameLink",
    "Heartbeat",
    "Link",
    "LinkFrame",
    "Unwatch",
    "Watch",
    "WatcheeTerminated",
    "address_host",
    "bind",
    "client_ssl_context",
    "close_server",
    "connect",
    "framed",
    "is_every_interface",
    "is_link_frame",
    "is_loopback",
    "link_body",
    "listen",
    "server_ssl_context",
    "socket_host",
    "verify_bind_security",
    "wait_server_closed",
]

ConnectionHandler: TypeAlias = Callable[
    [asyncio.StreamReader, asyncio.StreamWriter], None
]
"""What a listening endpoint does with each accepted connection.

Synchronous on purpose. It runs as the connection is made, which is the one
moment nothing can cancel, so it is where the endpoint takes ownership of the
socket before it hands the reader to a task that a shutdown could cancel.
"""

CLOSE_GRACE: Final = 1.0
"""Seconds a closing link has to send what is still in its write buffer.

Long enough for the last frames of an ordinary close, such as a heartbeat or a
watch reply written just before it, to reach a peer that is reading. A peer
that is not reading will never take them, and the link is aborted when this
runs out.
"""

MINIMUM_TLS_VERSION: Final = ssl.TLSVersion.TLSv1_2
"""The oldest TLS either end of a link accepts.

Set on both contexts rather than left to `ssl.create_default_context`, whose
floor depends on the Python build and the OpenSSL configuration it was built
against. On some of them it is whatever OpenSSL still supports.
"""

HANDSHAKE_FRAME_BYTES: Final = 4096
"""The largest frame a link reads while it is being handshaken.

A hello is a few hundred bytes, and the peer has proved nothing yet when it
sends one. Reading it under `max_frame_bytes`, 4 MiB by default, let each
unauthenticated connection make the listener buffer that much.
"""

LINK_PREFIX: Final = b'{"link":'
"""What a link frame opens with, and a message frame never does.

Every link frame model below declares `link` as its first field, so
`model_dump_json` emits it first and this prefix is a fact about the encoding
rather than a hope about it.
"""


class LinkFrame(BaseModel):
    """Base for the transport's own frames, which no actor ever sees."""

    model_config = {"frozen": True}


class Heartbeat(LinkFrame):
    """Proof that a silent peer is still there.

    Written on an idle association every `heartbeat_interval`. The receiving
    end records when it arrived and does nothing else with it. What to
    conclude when heartbeats stop is the failure detector's decision, not the
    reader's.
    """

    link: str = "heartbeat"
    """The frame kind, first in the encoding so `LINK_PREFIX` holds."""


class Watch(LinkFrame):
    """Ask a peer to report when one of its actors stops."""

    link: str = "watch"
    """The frame kind, first in the encoding so `LINK_PREFIX` holds."""

    watchee: str
    """The actor to watch, in the receiving system's path space, uid included.
    A uid that no longer matches is answered at once, since that incarnation is
    already over."""

    watcher: str
    """Who is watching, in the sending system's path space. The receiver never
    resolves it. It is an opaque key that comes back on the answer, which is
    what keeps a watch from being a way to address actors on the watcher."""


class Unwatch(LinkFrame):
    """Withdraw a watch. The pair of paths identifies which one."""

    link: str = "unwatch"
    """The frame kind, first in the encoding so `LINK_PREFIX` holds."""

    watchee: str
    """The actor being watched, in the receiving system's path space."""

    watcher: str
    """Who was watching, in the sending system's path space."""


class WatcheeTerminated(LinkFrame):
    """Report that a watched actor has stopped.

    Sent by the node that owns the actor, so it means the actor really did
    stop. A watcher that is told the same thing because the link went silent
    is being told a guess, and that one is decided locally and never travels.
    """

    link: str = "terminated"
    """The frame kind, first in the encoding so `LINK_PREFIX` holds."""

    watchee: str
    """The actor that stopped, in the sending system's path space."""

    watcher: str
    """Who was watching, in the receiving system's path space, as they said it."""


class Link(Protocol):
    """One open connection, as everything above the transport uses it.

    A protocol rather than the class, so that a test can put a link that
    drops, delays or swallows frames where a real one goes and exercise the
    failure detector without breaking anything real.
    """

    @property
    def peer(self) -> str:
        """The socket address on the other end, for a log line."""
        ...

    async def read_frame(self) -> bytes:
        """Read one complete frame, prefix included."""
        ...

    async def write_frame(self, data: bytes) -> None:
        """Write one complete frame and wait for the buffer to drain."""
        ...

    async def write_link(self, message: LinkFrame) -> None:
        """Write one of the transport's own frames."""
        ...

    async def close(self) -> None:
        """Close the connection, ignoring how it ends."""
        ...


def is_link_frame(frame: bytes) -> bool:
    """Whether a complete frame belongs to the transport rather than an actor.

    Args:
        frame: One complete frame, length prefix included.

    Returns:
        `True` for the handshake and heartbeat frames this module writes.
    """
    return frame[LENGTH_PREFIX : LENGTH_PREFIX + len(LINK_PREFIX)] == LINK_PREFIX


def link_body(frame: bytes) -> dict[str, Any]:
    """Read a link frame's JSON object.

    Args:
        frame: One complete link frame, length prefix included.

    Returns:
        The decoded object.

    Raises:
        MessageDecodingError: If the body is not a JSON object.
    """
    try:
        parsed = json.loads(frame[LENGTH_PREFIX:])
    except (ValueError, RecursionError) as error:
        # Deep nesting raises RecursionError, which is not a ValueError. Before
        # the handshake it would escape `accept` from a peer with no secret.
        raise MessageDecodingError(f"link frame is not JSON: {error}") from error
    if not isinstance(parsed, dict):
        msg = f"a link frame is a JSON object, got {type(parsed).__name__}"
        raise MessageDecodingError(msg)
    return parsed


def framed(body: bytes) -> bytes:
    """Put a length prefix in front of an encoded body."""
    return len(body).to_bytes(LENGTH_PREFIX, "big") + body


class FrameLink:
    """One TCP connection, read and written a whole frame at a time.

    Not thread-safe, and not meant to be. A link is read by one task and
    written by one actor, both on the system's own loop.
    """

    __slots__ = ("_max_frame_bytes", "_peer", "_reader", "_writer")

    def __init__(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        *,
        max_frame_bytes: int,
    ) -> None:
        """Bind a link to an open stream pair.

        Args:
            reader: The read half.
            writer: The write half.
            max_frame_bytes: Refuse an inbound frame declaring more than this,
                from its length prefix and before its body is read.
        """
        self._reader = reader
        self._writer = writer
        self._max_frame_bytes = max_frame_bytes
        self._peer = _describe_socket(writer)

    @property
    def peer(self) -> str:
        """The socket address on the other end, for a log line.

        The handshake establishes the dialable address of the system over
        there. This is only where the packets come from, which is not always
        the same thing, and is still what a reader wants in a log.
        """
        return self._peer

    async def read_frame(self) -> bytes:
        """Read one complete frame, prefix included.

        Returns:
            The frame, ready to be classified and handed on.

        Raises:
            FrameTooLargeError: If the declared length is over the limit. The
                body is not read, so a peer announcing a gigabyte costs only
                a header.
            MessageDecodingError: If the prefix is malformed.
            asyncio.IncompleteReadError: If the peer closed, either cleanly
                between frames or part-way through one. Both mean the link is
                over, and the association reports them the same way.
            OSError: If the connection failed.
        """
        prefix = await self._reader.readexactly(LENGTH_PREFIX)
        length = frame_length(prefix, max_frame_bytes=self._max_frame_bytes)
        body = await self._reader.readexactly(length)
        return prefix + body

    async def write_frame(self, data: bytes) -> None:
        """Write one complete frame and wait for the buffer to drain.

        The drain is what makes a slow peer show up as a slow actor. The
        association waits here, its mailbox fills, and the overflow strategy
        decides what happens. The write buffer never grows without a limit.

        Args:
            data: One complete frame, length prefix included.

        Raises:
            OSError: If the connection failed.
        """
        self._writer.write(data)
        await self._writer.drain()

    async def write_link(self, message: LinkFrame) -> None:
        """Write one of the transport's own frames.

        Args:
            message: The link frame to send.

        Raises:
            OSError: If the connection failed.
        """
        await self.write_frame(framed(message.model_dump_json().encode()))

    async def read_link(self, timeout: float) -> dict[str, Any]:  # noqa: ASYNC109 - the handshake deadline
        """Read one handshake frame, refusing anything else.

        The frame is capped at `HANDSHAKE_FRAME_BYTES` rather than at the
        link's own limit, because the peer has not proved anything yet.

        Args:
            timeout: Seconds to wait for it.

        Returns:
            The decoded object.

        Raises:
            FrameTooLargeError: If the frame declares more than
                `HANDSHAKE_FRAME_BYTES`.
            MessageDecodingError: If what arrived was not a link frame.
            TimeoutError: If nothing arrived in time.
            asyncio.IncompleteReadError: If the peer closed first.
            OSError: If the connection failed.
        """
        limit = min(HANDSHAKE_FRAME_BYTES, self._max_frame_bytes)
        async with asyncio.timeout(timeout):
            prefix = await self._reader.readexactly(LENGTH_PREFIX)
            length = frame_length(prefix, max_frame_bytes=limit)
            data = prefix + await self._reader.readexactly(length)
        if not is_link_frame(data):
            msg = "expected a link frame before any message frame"
            raise MessageDecodingError(msg)
        return link_body(data)

    async def close(self) -> None:
        """Close the connection, ignoring how it ends, within a bounded time.

        A link is closed because something already went wrong or because the
        system is going away, and neither is improved by an error raised on the
        way out.

        A graceful close first sends what is already in the write buffer. A
        peer that stopped reading never takes it, and the close would then
        wait as long as TCP keeps the connection open, which can be forever.
        So the graceful close gets `CLOSE_GRACE` seconds, and the connection
        is aborted after that. The frames still buffered are lost, which is
        what at-most-once delivery already allows for a link that failed.

        A cancellation of the caller aborts the connection too, and is then
        raised. The caller may resume work after the close, and it must stop
        when it was told to.

        Raises:
            asyncio.CancelledError: If the caller was cancelled while waiting.
                The connection is aborted first.
        """
        self._writer.close()
        try:
            async with asyncio.timeout(CLOSE_GRACE):
                await self._writer.wait_closed()
        except (TimeoutError, OSError):
            self._writer.transport.abort()
        except asyncio.CancelledError:
            self._writer.transport.abort()
            raise

    async def __aenter__(self) -> Self:
        """Return the open link."""
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        """Close the link however the block ended."""
        await self.close()

    def __repr__(self) -> str:
        """Render the socket on the other end."""
        return f"FrameLink({self._peer!r})"


async def connect(
    host: str, port: int, *, max_frame_bytes: int, ssl_context: ssl.SSLContext | None
) -> FrameLink:
    """Dial a peer and return the link to it.

    Args:
        host: The canonical host the peer advertises. An IPv6 literal may be
            written in brackets, as an address writes it.
        port: Its port.
        max_frame_bytes: The inbound frame limit for this link.
        ssl_context: The client context, or `None` for plaintext.

    Returns:
        An open link, before any handshake.

    Raises:
        OSError: If the connection could not be made.
    """
    # The brackets belong to the address, not to the socket: the resolver
    # reads `[::1]` as a name and fails to find it. Stripped here, the bare
    # literal is also what TLS checks against the certificate's IP entry.
    reader, writer = await asyncio.open_connection(
        socket_host(host), port, ssl=ssl_context
    )
    return FrameLink(reader, writer, max_frame_bytes=max_frame_bytes)


class BindSettings(Protocol):
    """Where something listens, which is all `bind` needs to know.

    Both [RemoteSettings][tapio.settings.RemoteSettings] and
    [ManagementSettings][tapio.settings.ManagementSettings] fit it. The two
    ports are unalike in every other way, so this names the two fields they do
    share rather than handing one port's settings class to the other's code.
    """

    @property
    def bind_host(self) -> str:
        """The interface to listen on."""

    @property
    def bind_port(self) -> int:
        """The port to listen on, or `0` to take whatever the OS hands out."""


def bind(settings: BindSettings) -> socket.socket:
    """Bind and listen, synchronously, so the port is known before anything runs.

    Binding here rather than inside the server task lets a caller given
    `bind_port=0` know the port it got before it hands anyone a way to reach
    it. Remoting needs that so its canonical address is settled before the
    first ref writes itself down, and the management port needs it so a node
    can say where an operator reaches it.

    Args:
        settings: Where to listen.

    Returns:
        A listening socket, not yet accepting.

    Raises:
        OSError: If the address could not be bound.
    """
    # IPv6 only when the host is written as an IPv6 literal. Guessing the
    # address family from anything else is guessing about someone's network.
    family = socket.AF_INET6 if ":" in settings.bind_host else socket.AF_INET
    listener = socket.create_server(
        (socket_host(settings.bind_host), settings.bind_port), family=family
    )
    listener.setblocking(False)
    return listener


async def listen(
    handler: ConnectionHandler,
    listener: socket.socket,
    *,
    ssl_context: ssl.SSLContext | None,
    handshake_timeout: float | None = None,
) -> asyncio.Server:
    """Start accepting on an already-bound socket.

    Args:
        handler: Called with the reader and writer of each accepted connection.
        listener: The socket returned by `bind`.
        ssl_context: The server context, or `None` for plaintext.
        handshake_timeout: Seconds a connection has to finish its TLS
            handshake, or `None` for asyncio's default of 60. The handler
            only runs once TLS is done, so a deadline the handler keeps
            starts too late to cover a peer that never starts TLS.

    Returns:
        The running server.
    """
    return await asyncio.start_server(
        handler,
        sock=listener,
        ssl=ssl_context,
        ssl_handshake_timeout=handshake_timeout if ssl_context is not None else None,
    )


async def close_server(server: asyncio.Server, listener: socket.socket) -> None:
    """Stop a server accepting, without losing a connection it already accepted.

    This does not wait for the connections to close. Since Python 3.12,
    `Server.wait_closed` returns only once every connection the server
    accepted has closed, and the caller still owns some of them, such as one
    still being handshaken. Waiting here would let a peer that says nothing
    hold the caller's shutdown until it gives up. The caller closes what it
    owns first, then calls `wait_server_closed`.

    The selector event loop accepts a connection in one step and builds its
    transport in a task that runs a turn later. If `Server.close` runs in
    between, that task fails an assertion inside the transport's constructor.
    asyncio swallows the error and drops the half-built transport with its
    socket still open. The handler is never called, so the caller never
    learns the socket exists and cannot close it. The socket stays open until
    the garbage collector finds it and warns about it, during whatever code
    happens to be running at that moment. Python 3.11 to 3.15 all behave this
    way.

    So this stops accepting first, then lets the loop run one turn, and only
    then closes the server. In that turn every connection already accepted
    gets its transport and reaches the handler. The handler can then close
    it like any other connection that arrives during shutdown.

    Args:
        server: The server to close.
        listener: The socket it accepts on.
    """
    loop = asyncio.get_running_loop()
    # This removes the loop's accept callback. `Server.close` would remove it
    # too, but it also marks the server closed, and that mark is what the
    # pending transport tasks fail on. A proactor loop, on Windows, accepts
    # without a reader and raises `NotImplementedError` here. The close below
    # still runs there.
    with contextlib.suppress(NotImplementedError):
        loop.remove_reader(listener.fileno())
    try:
        # One turn is enough. Every pending transport task was created before
        # this point, so the loop runs its first step, which builds the
        # transport, before it resumes this coroutine.
        await asyncio.sleep(0)
    finally:
        server.close()


async def wait_server_closed(server: asyncio.Server) -> None:
    """Close what is left of a closed server's connections, and wait for them.

    Called once the caller has closed every connection it owns. What is left
    is a connection the caller never saw, which is one still in its TLS
    handshake. Python 3.13 and later can close those at once. Earlier versions
    wait for the TLS handshake deadline that `listen` was given.

    Args:
        server: A server already passed to `close_server`.
    """
    close_clients = getattr(server, "close_clients", None)
    if close_clients is not None:
        close_clients()
    with contextlib.suppress(OSError, asyncio.CancelledError):
        await server.wait_closed()


def verify_bind_security(settings: RemoteSettings) -> None:
    """Refuse to listen beyond loopback with nothing for a peer to prove.

    Args:
        settings: The remoting configuration about to be used.

    Raises:
        InsecureRemoteConfig: If `bind_host` is not a loopback address and no
            `secret` is set.
    """
    if settings.secret is not None or is_loopback(settings.bind_host):
        return
    # An empty host is spelled out, because it reads like a setting nobody
    # filled in rather than like the every-interface bind it actually is.
    host = (
        "'' (which means every interface)"
        if not settings.bind_host
        else repr(settings.bind_host)
    )
    msg = (
        f"remoting is configured to bind {host} with no secret. "
        "A port that accepts frames naming actor paths and message types is a "
        "serious surface, so binding beyond loopback requires "
        "RemoteSettings(secret=...); bind 127.0.0.1 instead if this system is "
        "only meant to be reachable from its own host."
    )
    raise InsecureRemoteConfig(msg)


def is_loopback(host: str) -> bool:
    """Whether a bind host names this machine and nothing else.

    The empty string is not one of them, however much it looks like an absent
    setting. `socket.create_server` reads it as `INADDR_ANY`, so it is
    `0.0.0.0` written differently, and treating it as loopback let a system
    listen to the world with nothing for a peer to prove.
    """
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(socket_host(host)).is_loopback
    except ValueError:
        # A name that is not an address literal. It might resolve to loopback,
        # it might not. Guessing wrong leaves an open port, so it refuses to
        # guess.
        return False


def is_every_interface(host: str) -> bool:
    """Whether a host stands for every interface rather than for one machine.

    That is the empty string, `0.0.0.0` and `::`, however they are written. A
    system can listen on such a host, but a peer cannot dial it.
    """
    if not host:
        return True
    bare = socket_host(host)
    try:
        return ipaddress.ip_address(bare).is_unspecified
    except ValueError:
        pass
    try:
        # A socket call also takes the short forms, such as `0`, that
        # `ipaddress` refuses.
        return not any(socket.inet_aton(bare))
    except OSError:
        return False


def socket_host(host: str) -> str:
    """Spell a host the way a socket call wants it.

    An address writes an IPv6 literal in brackets, `[::1]`, so the port that
    follows it is not ambiguous. A socket call wants it bare, and reads the
    bracketed form as a name to resolve.

    Args:
        host: A host as an address or a setting writes it.

    Returns:
        The host without the brackets, or unchanged when it had none.
    """
    if host.startswith("[") and host.endswith("]"):
        return host[1:-1]
    return host


def address_host(host: str) -> str:
    """Spell a host the way an address writes it.

    The inverse of `socket_host`. A bare IPv6 literal gets brackets, so a
    setting written as `::1` and one written as `[::1]` give the same address.

    Args:
        host: A host as a setting or a socket call writes it.

    Returns:
        The host, bracketed if it is a bare IPv6 literal.
    """
    if ":" in host and not host.startswith("["):
        return f"[{host}]"
    return host


def server_ssl_context(tls: TLSSettings) -> ssl.SSLContext:
    """Build the context this system presents to peers that dial it.

    Args:
        tls: The certificate settings.

    Returns:
        A server context, requiring a client certificate when `cafile` is set.

    Raises:
        OSError: If a certificate or key file cannot be read.
    """
    context = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
    context.minimum_version = MINIMUM_TLS_VERSION
    context.load_cert_chain(tls.certfile, tls.keyfile)
    if tls.cafile is not None:
        context.load_verify_locations(tls.cafile)
        context.verify_mode = ssl.CERT_REQUIRED
    return context


def client_ssl_context(tls: TLSSettings) -> ssl.SSLContext:
    """Build the context this system uses when it dials a peer.

    Args:
        tls: The certificate settings.

    Returns:
        A client context, presenting this system's own certificate so a peer
        configured for mutual authentication can check it.

    Raises:
        OSError: If a certificate or key file cannot be read.
    """
    context = ssl.create_default_context(ssl.Purpose.SERVER_AUTH, cafile=tls.cafile)
    context.minimum_version = MINIMUM_TLS_VERSION
    context.check_hostname = tls.check_hostname
    context.load_cert_chain(tls.certfile, tls.keyfile)
    return context


def _describe_socket(writer: asyncio.StreamWriter) -> str:
    """Render the far end of a stream as `host:port`, or say it is unknown."""
    peer = writer.get_extra_info("peername")
    if isinstance(peer, tuple) and len(peer) >= 2:
        return f"{peer[0]}:{peer[1]}"
    return "an unknown peer"
