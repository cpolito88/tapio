"""Tests for the handshake, mostly from the receiving end."""

import asyncio
import contextlib
import json
import logging
import socket
from collections.abc import AsyncIterator
from typing import Any

import pytest

from tapio.actor import ActorSystem, DeadLetter
from tapio.errors import HandshakeError
from tapio.remote.address import Address
from tapio.remote.codec import encode
from tapio.remote.handshake import introduce
from tapio.remote.protocol import PROTOCOL_VERSION
from tapio.remote.transport import FrameLink, connect, framed
from tapio.testkit import assert_no_leaked_tasks
from tapio.version import __version__
from tests.failures import eventually
from tests.remote.peers import (
    GHOST,
    Tick,
    counting,
    dial,
    dial_raw,
    relay,
    remoting,
    uri,
)

EVIL = Address(system="evil", host="10.6.6.6", port=6666)


@pytest.fixture
async def guarded() -> AsyncIterator[ActorSystem]:
    """A system that requires a secret."""
    running = ActorSystem("beta", remoting(secret="shh"))
    try:
        yield running
    finally:
        await running.terminate()


@pytest.fixture
async def honest() -> AsyncIterator[ActorSystem]:
    """A system holding the same secret as `guarded`, made to dial a relay."""
    running = ActorSystem("alpha", remoting(secret="shh"))
    try:
        yield running
    finally:
        await running.terminate()


async def closed(link: FrameLink) -> bool:
    """Whether the peer closed the link."""
    try:
        await link.read_frame()
    except (asyncio.IncompleteReadError, ConnectionError):
        return True
    return False


async def test_a_peer_that_says_who_it_is_gets_a_welcome(beta: ActorSystem):
    link = await dial(beta)
    try:
        assert beta.remote is not None
        # `dial` has read the welcome. The association is keyed by the address
        # the peer advertised, not the socket it dialled from: only the
        # advertised one can be dialled back.
        await eventually(lambda: beta.remote.associations != ())  # type: ignore[union-attr]
    finally:
        await link.close()


async def test_a_refused_peer_is_told_why_before_any_welcome(beta: ActorSystem):
    # A refusal decided after the welcome reaches the dialler as a link that
    # closed, after it may already have written to it. Decided before, it is
    # a frame saying so, and it names nothing about the system that sent it.
    assert beta.remote is not None
    beta.remote.quarantine(GHOST, "the test gave up on it")
    link = await dial(beta, welcome=False)
    try:
        answer = await link.read_link(2.0)
        assert answer == {
            "link": "declined",
            "reason": "the test gave up on it",
            "superseded": False,
        }
        assert await closed(link)
        assert beta.remote.associations == ()
    finally:
        await link.close()


async def test_the_protocol_must_match(beta: ActorSystem):
    # A wire format that half works is worse than one that refuses.
    link = await dial(beta, protocol=99, welcome=False)
    try:
        assert await closed(link)
        assert beta.remote is not None
        assert beta.remote.associations == ()
    finally:
        await link.close()


async def test_a_peer_on_another_release_is_welcome(beta: ActorSystem):
    # The link is pinned to the wire protocol, not to the library version, so
    # a fleet can roll from one release to the next instead of stopping to
    # swap every node at once.
    link = await dial(beta, version="99.0.0")
    try:
        assert beta.remote is not None
        await eventually(lambda: beta.remote.associations != ())  # type: ignore[union-attr]
    finally:
        await link.close()


async def test_a_peer_with_no_address_to_dial_is_refused(beta: ActorSystem):
    # A peer advertising no address cannot be answered at.
    link = await dial(beta, address=Address(system="ghost"), welcome=False)
    try:
        assert await closed(link)
    finally:
        await link.close()


async def test_a_peer_whose_name_and_address_disagree_is_refused(beta: ActorSystem):
    link = await dial(beta, system="someone-else", welcome=False)
    try:
        assert await closed(link)
    finally:
        await link.close()


async def test_a_peer_that_writes_nonsense_instead_of_a_hello_is_refused(
    beta: ActorSystem,
):
    port = beta.address.port
    assert port is not None
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        writer.write(b"\x00\x00\x00\x05hello")
        await writer.drain()
        with pytest.raises(asyncio.IncompleteReadError):
            await reader.readexactly(4096)
    finally:
        writer.close()
        # Awaited, not just asked for: a transport still closing when the loop
        # goes away is collected unclosed, and this suite turns that warning
        # into an error at whichever test happens to run next.
        await writer.wait_closed()


async def test_a_peer_that_answers_the_challenge_is_let_in(guarded: ActorSystem):
    link = await dial(guarded, secret="shh")
    try:
        assert guarded.remote is not None
        await eventually(lambda: guarded.remote.associations != ())  # type: ignore[union-attr]
    finally:
        await link.close()


async def test_a_peer_with_the_wrong_answer_is_refused(guarded: ActorSystem):
    link = await dial(guarded, proof="not-the-answer", welcome=False)
    try:
        assert await closed(link)
        assert guarded.remote is not None
        assert guarded.remote.associations == ()
    finally:
        await link.close()


async def test_a_peer_with_no_answer_at_all_is_refused(guarded: ActorSystem):
    link = await dial(guarded, welcome=False)
    try:
        assert await closed(link)
    finally:
        await link.close()


async def test_a_proof_that_is_not_ascii_is_refused_and_closed(guarded: ActorSystem):
    # compare_digest on str raises TypeError for a non-ASCII character, which
    # used to end the handshake task with the socket still open.
    link = await dial(guarded, proof="\u00e9", welcome=False)
    try:
        async with asyncio.timeout(2.0):
            assert await closed(link)
    finally:
        await link.close()


@pytest.mark.parametrize(
    "rewrite",
    [{"system": EVIL.system, "address": str(EVIL)}, {"uid": 6666}],
    ids=["address", "uid"],
)
async def test_a_relay_cannot_pass_a_dialler_proof_off_under_another_identity(
    guarded: ActorSystem, honest: ActorSystem, rewrite: dict[str, object]
):
    # The relay holds no secret. It hands the guarded system's challenge to an
    # honest dialler, and passes the answer on with the identity rewritten.
    # The proof covers the identity it was written beside, so it fails.
    def rewritten(hello: dict[str, Any]) -> dict[str, Any]:
        return hello | rewrite

    async with relay(guarded, client_hello=rewritten) as (address, seen):
        remote = await honest.resolve(f"{address}/user/ticker#1", expect=Tick)
        remote.tell(Tick(n=1))

        await eventually(lambda: bool(seen))
        assert seen[0] == "target closed"
        assert guarded.remote is not None
        assert guarded.remote.associations == ()


async def test_a_relay_cannot_pass_a_welcome_off_as_its_own(
    guarded: ActorSystem, honest: ActorSystem
):
    # The other direction. The relay passes the dialler's answer through
    # untouched, and rewrites the welcome to name the relay's own address,
    # which is the one the dialler dialled. The welcome's proof covers the
    # identity it was written beside, so the dialler refuses it.
    where: list[str] = []

    def as_the_relay(welcome: dict[str, Any]) -> dict[str, Any]:
        return welcome | {"address": where[0]}

    async with relay(guarded, welcome=as_the_relay) as (address, seen):
        where.append(str(address))
        remote = await honest.resolve(f"{address}/user/ticker#1", expect=Tick)
        remote.tell(Tick(n=1))

        await eventually(lambda: len(seen) >= 2)
        assert seen[:2] == ["target sent welcome", "dialler closed"]


async def test_a_refused_peer_gets_nothing_delivered(guarded: ActorSystem):
    # No frames are read after a failed handshake, so writing a message right
    # behind a bad hello is not a way in.
    seen: list[int] = []
    ticker = guarded.spawn(counting(seen), "ticker")
    link = await dial(guarded, proof="wrong", welcome=False)
    try:
        # The peer may already have hung up, which is the point of the test.
        with contextlib.suppress(OSError):
            await link.write_frame(encode(Tick(n=1), to=ticker.path))
        assert await closed(link)
        assert seen == []
    finally:
        await link.close()


async def test_dialling_something_that_is_not_tapio_fails_as_a_handshake(
    alpha: ActorSystem,
):
    # The dial fails, so what was queued for the peer is dead-lettered rather
    # than silently never landing.
    async def rude(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        writer.close()
        await writer.wait_closed()

    listener = await asyncio.start_server(rude, "127.0.0.1", 0)
    port = listener.sockets[0].getsockname()[1]
    try:
        reasons: list[str] = []
        alpha.dead_letters.subscribe(lambda letter: reasons.append(letter.reason))
        remote = await alpha.resolve(
            f"tapio://stranger@127.0.0.1:{port}/user/ticker#1", expect=Tick
        )
        remote.tell(Tick(n=1))

        await eventually(lambda: bool(reasons))
    finally:
        listener.close()
        await listener.wait_closed()


async def test_the_first_frame_names_nothing_about_the_system(beta: ActorSystem):
    # A listening port answers anything that can reach it, so whatever it says
    # first is readable for the cost of one connection. It used to volunteer
    # the system name, the canonical address, the incarnation uid and the exact
    # release, which is a deployment's identity handed to a scanner.
    port = beta.address.port
    assert port is not None
    link = await connect("127.0.0.1", port, max_frame_bytes=65536, ssl_context=None)
    try:
        hello = await link.read_link(2.0)

        assert hello["link"] == "server-hello"
        assert set(hello) == {"link", "protocol", "nonce"}
        # Said another way, so that a field added later without thought fails
        # this rather than passing it.
        said = json.dumps(hello)
        assert beta.name not in said
        assert str(beta.address) not in said
        assert str(beta.uid) not in said
        assert __version__ not in said
    finally:
        await link.close()


async def test_the_welcome_names_the_system_once_the_peer_has_answered(
    beta: ActorSystem,
):
    # The identity is not withheld, only deferred to the first point at which
    # the peer reading it has proved it holds the secret.
    port = beta.address.port
    assert port is not None
    link = await connect("127.0.0.1", port, max_frame_bytes=65536, ssl_context=None)
    try:
        hello = await link.read_link(2.0)
        await link.write_frame(
            framed(
                json.dumps(
                    {
                        "link": "client-hello",
                        "system": "ghost",
                        "address": str(GHOST),
                        "uid": 99,
                        "protocol": hello["protocol"],
                        "version": __version__,
                        "nonce": "0" * 32,
                        "proof": "",
                    }
                ).encode()
            )
        )

        welcome = await link.read_link(2.0)

        assert welcome["link"] == "welcome"
        assert welcome["system"] == beta.name
        assert welcome["address"] == str(beta.address)
        assert welcome["uid"] == beta.uid
        assert welcome["version"] == __version__
    finally:
        await link.close()


async def test_a_dialler_refuses_a_protocol_mismatch_before_naming_itself(
    alpha: ActorSystem,
):
    # The check runs against the server-hello, so a peer speaking something
    # else never learns who dialled it. The refusal has to survive not knowing
    # the peer's release, since the hello no longer carries one.
    said: list[bytes] = []

    async def wrong_protocol(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        try:
            writer.write(
                framed(
                    json.dumps(
                        {"link": "server-hello", "protocol": 99, "nonce": "0" * 32}
                    ).encode()
                )
            )
            await writer.drain()
            # Returns empty as soon as the dialler gives up, which is the
            # assertion: it closed without having written anything.
            with contextlib.suppress(asyncio.IncompleteReadError, ConnectionError):
                said.append(await reader.read(4096))
        finally:
            writer.close()
            with contextlib.suppress(OSError, asyncio.CancelledError):
                await writer.wait_closed()

    server = await asyncio.start_server(wrong_protocol, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    try:
        peer = Address(system="stranger", host="127.0.0.1", port=port)
        letters: list[DeadLetter] = []
        alpha.dead_letters.subscribe(letters.append)
        remote = await alpha.resolve(f"{peer}/user/ticker#1", expect=Tick)
        remote.tell(Tick(n=1))

        # The dial is refused and the message accounted for.
        await eventually(lambda: bool(letters))
        # And nothing this system knows about itself went out with it.
        assert alpha.name.encode() not in b"".join(said)
    finally:
        server.close()
        await server.wait_closed()


async def test_a_handshake_completing_while_the_endpoint_stops_is_closed_cleanly():
    # The window this guards: the endpoint's actor has begun terminating, so a
    # spawn under it is refused, but close() has not yet set _closed, so an
    # inbound handshake still runs to completion. The association _adopt starts
    # then fails its spawn with ActorSystemTerminating. That must be caught and
    # the link closed, not left to surface as an unretrieved task exception with
    # no actor to attribute it to.
    #
    # The window is held open on purpose by gating close(), so the race is a
    # certainty rather than a matter of scheduling luck.
    with assert_no_leaked_tasks():
        system = ActorSystem("alpha", remoting())
        endpoint = system.remote
        assert endpoint is not None
        parent = endpoint._parent
        assert parent is not None

        # close() parks here, so _closed stays False for the whole window.
        release_close = asyncio.Event()
        real_close = endpoint.close

        async def held_close() -> None:
            await release_close.wait()
            await real_close()

        endpoint.close = held_close  # type: ignore[method-assign]

        # A raw peer starts the handshake but withholds its client-hello, so the
        # endpoint's accept parks with the handshake task recorded.
        port = system.address.port
        assert port is not None
        link = await connect(
            "127.0.0.1", port, max_frame_bytes=1024 * 1024, ssl_context=None
        )
        await link.read_link(2.0)
        await eventually(lambda: bool(endpoint._held))
        held = next(iter(endpoint._held))
        handshake = held.reader
        assert handshake is not None

        # Terminating sets the endpoint cell terminating, then parks in the held
        # close(): _terminating is now True while _closed is still False.
        terminating = asyncio.create_task(system.terminate())
        await eventually(lambda: parent._terminating and not endpoint._closed)

        # Completing the handshake inside the window drives _adopt, whose spawn
        # is refused.
        await link.write_frame(
            framed(
                json.dumps(
                    {
                        "link": "client-hello",
                        "system": "ghost",
                        "address": str(GHOST),
                        "uid": 7,
                        "protocol": PROTOCOL_VERSION,
                        "version": __version__,
                        "nonce": "0" * 32,
                        "proof": "",
                    }
                ).encode()
            )
        )

        # Awaiting the handshake task retrieves the exception it used to end
        # with, so the difference this captures is the task's own outcome, not a
        # collection-time warning. Cleanup runs before the assertion, so a
        # failure reads as the refusal it is rather than as leaked tasks.
        result = await asyncio.wait_for(
            asyncio.gather(handshake, return_exceptions=True), 5.0
        )

        release_close.set()
        await asyncio.wait_for(terminating, 5.0)
        with contextlib.suppress(OSError, asyncio.IncompleteReadError, ConnectionError):
            await link.close()

    # The handshake finished cleanly instead of raising ActorSystemTerminating.
    assert list(result) == [None], result


def _hello(**overrides: object) -> dict[str, object]:
    """A client-hello that would be accepted, before the test spoils one field."""
    body: dict[str, object] = {
        "link": "client-hello",
        "system": "ghost",
        "address": str(GHOST),
        "uid": 99,
        "protocol": PROTOCOL_VERSION,
        "version": __version__,
        "nonce": "0" * 32,
        "proof": "",
    }
    body.update(overrides)
    return body


async def test_a_peer_that_advertises_a_non_address_is_refused():
    # The address keys the association and is what this system would dial
    # back, so a peer that cannot state one is refused before any message
    # frame is read. Unaddressable is already covered; this is the string
    # that does not parse at all.
    with assert_no_leaked_tasks():
        system = ActorSystem("beta", remoting())
        try:
            link = await dial_raw(system, _hello(address="not an address"))
            try:
                assert await closed(link)
                assert system.remote is not None
                assert system.remote.associations == ()
            finally:
                await link.close()
        finally:
            await system.terminate()


async def test_a_frame_of_the_wrong_kind_is_refused():
    # A heartbeat where a client-hello belongs. The handshake reads the one
    # frame it is expecting and refuses anything else, rather than looking for
    # the fields it wants in whatever turned up.
    with assert_no_leaked_tasks():
        system = ActorSystem("beta", remoting())
        try:
            link = await dial_raw(system, {"link": "heartbeat"})
            try:
                assert await closed(link)
                assert system.remote is not None
                assert system.remote.associations == ()
            finally:
                await link.close()
        finally:
            await system.terminate()


async def test_a_client_hello_that_fails_its_own_model_is_refused():
    # Malformed rather than wrong: the frame names itself correctly and then
    # fails validation. It has to be refused as a HandshakeError, which is
    # what the endpoint catches. A ValidationError escaping here would miss
    # that clause, die in a task nobody awaits, and leave the socket open,
    # which is why the leak invariant is asserted with the close.
    with assert_no_leaked_tasks():
        system = ActorSystem("beta", remoting())
        try:
            link = await dial_raw(system, {"link": "client-hello", "system": "x"})
            try:
                assert await closed(link)
                assert system.remote is not None
                assert system.remote.associations == ()
            finally:
                await link.close()
        finally:
            await system.terminate()


async def test_both_ends_log_the_release_the_other_runs(
    alpha: ActorSystem, beta: ActorSystem, caplog: pytest.LogCaptureFixture
):
    ticker = beta.spawn(counting([]), "ticker")
    remote = await alpha.resolve(uri(beta, ticker), expect=Tick)

    with caplog.at_level(logging.DEBUG, logger="tapio.remote"):
        remote.tell(Tick(n=1))
        await eventually(lambda: caplog.text.count("which runs tapio") == 2)

    runs = f"which runs tapio {__version__!r}"
    lines = [r.getMessage() for r in caplog.records if runs in r.getMessage()]
    assert sorted(line.split(",")[0] for line in lines) == sorted(
        [f"dialled {beta.address}", f"{alpha.address} dialled"]
    )


async def test_a_release_that_is_not_one_cannot_forge_a_log_line(
    beta: ActorSystem, caplog: pytest.LogCaptureFixture
):
    with caplog.at_level(logging.DEBUG, logger="tapio.remote"):
        link = await dial(beta, version="1.0\nWARNING forged " + "x" * 1000)
        await eventually(lambda: "which runs tapio" in caplog.text)
        await link.close()

    (line,) = [r.getMessage() for r in caplog.records if "which runs" in r.getMessage()]
    assert "\n" not in line
    assert len(line) < 250


async def test_a_refused_release_cannot_forge_a_log_line(
    beta: ActorSystem, caplog: pytest.LogCaptureFixture
):
    forged = "1.0\nCRITICAL forged\x1b[2J" + "x" * 1000
    link = await dial(beta, protocol=99, version=forged, welcome=False)
    try:
        await eventually(lambda: "the peer runs tapio" in caplog.text)
    finally:
        await link.close()

    (line,) = [r.getMessage() for r in caplog.records if "runs tapio" in r.getMessage()]
    assert "\n" not in line
    assert "\x1b" not in line
    assert "x" * 100 not in line


@pytest.mark.parametrize("superseded", [False, True])
async def test_a_decline_cannot_forge_a_log_line(superseded: bool):
    # Not proved by an HMAC, so anything on the path can write one.
    here, there = socket.socketpair()
    near = FrameLink(*await asyncio.open_connection(sock=here), max_frame_bytes=4096)
    far = FrameLink(*await asyncio.open_connection(sock=there), max_frame_bytes=4096)
    hello = {"link": "server-hello", "protocol": PROTOCOL_VERSION, "nonce": "0" * 32}
    declined = {
        "link": "declined",
        "reason": "no\nCRITICAL forged\x1b[2J",
        "superseded": superseded,
    }
    try:
        for frame in (hello, declined):
            await far.write_frame(framed(json.dumps(frame).encode()))
        with pytest.raises(HandshakeError) as refused:
            await introduce(near, address=GHOST, uid=1, secret=None, timeout=2.0)
    finally:
        await near.close()
        await far.close()

    assert "forged" in str(refused.value)
    assert "\n" not in str(refused.value)
    assert "\x1b" not in str(refused.value)
