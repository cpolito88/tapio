"""Giving up on a peer, and what it costs to be wrong about it."""

import asyncio
from datetime import timedelta

import pytest

from tapio import DeadLetter, DeadLetterReason
from tapio.actor import ActorSystem
from tapio.errors import ActorSystemTerminating, HandshakeError
from tapio.remote.failure import (
    DeadlineDetector,
    DownAlone,
    PeerReachable,
    PeerUnreachable,
    PhiAccrualDetector,
)
from tapio.testkit import assert_no_leaked_tasks, two_nodes
from tests.failures import eventually
from tests.internals import endpoint
from tests.remote.peers import (
    GHOST,
    Tick,
    counting,
    dial,
    remoting,
    stalled_writes,
    uri,
    watching,
)


async def test_the_detector_gives_up_only_after_the_window():
    detector = DeadlineDetector(unreachable_after=1.0, started_at=100.0)

    assert detector.is_available(100.5)
    assert not detector.is_available(101.5)
    detector.heartbeat(101.0)
    assert detector.is_available(101.5)


def _phi_detector(started_at: float = 0.0, pause: float = 0.0) -> PhiAccrualDetector:
    """A phi detector on a one-second rhythm, for the unit tests below."""
    return PhiAccrualDetector(
        started_at=started_at,
        threshold=8.0,
        acceptable_pause=pause,
        first_interval_estimate=1.0,
    )


def test_phi_accrual_believes_a_peer_that_answers_on_its_rhythm():
    detector = _phi_detector()
    now = 0.0
    for _ in range(50):
        now += 1.0
        detector.heartbeat(now)
        # A beat that arrives on the interval the detector has learned barely
        # raises suspicion at all.
        assert detector.is_available(now + 0.1)


def test_phi_accrual_gives_up_when_silence_outlasts_the_rhythm():
    detector = _phi_detector()
    now = 0.0
    for _ in range(50):
        now += 1.0
        detector.heartbeat(now)

    # One interval late is still within reason; ten is a peer that is gone.
    assert detector.is_available(now + 1.0)
    assert not detector.is_available(now + 10.0)


def test_phi_accrual_rises_without_bound_as_silence_grows():
    detector = _phi_detector()
    now = 0.0
    for _ in range(50):
        now += 1.0
        detector.heartbeat(now)

    # Suspicion only ever climbs while nothing new arrives, so a peer never
    # flickers back to reachable on the strength of more silence.
    previous = -1.0
    for elapsed in (0.0, 0.5, 1.0, 2.0, 5.0, 10.0):
        phi = detector.phi(now + elapsed)
        assert phi >= previous
        previous = phi


def test_phi_accrual_rides_out_a_pause_within_the_acceptable_window():
    strict = _phi_detector(pause=0.0)
    lax = _phi_detector(pause=3.0)
    now = 0.0
    for _ in range(50):
        now += 1.0
        strict.heartbeat(now)
        lax.heartbeat(now)

    # A pause of two and a half seconds is death to the strict detector and a
    # tolerated hiccup to the one told to expect pauses.
    assert not strict.is_available(now + 2.5)
    assert lax.is_available(now + 2.5)


def test_phi_accrual_is_patient_before_the_first_real_answer():
    # Only the seed estimate, no real beat yet: a freshly watched peer is not
    # suspected for staying quiet through roughly one expected interval, but
    # unbroken silence still catches up with it.
    detector = _phi_detector(started_at=100.0)
    assert detector.is_available(101.0)
    assert not detector.is_available(110.0)


def test_phi_accrual_ignores_an_interval_that_did_not_advance():
    # Two arrivals credited to one instant, or a clock that stepped back, say
    # nothing about the rhythm and must not poison the estimate.
    detector = _phi_detector(started_at=10.0)
    detector.heartbeat(10.0)
    detector.heartbeat(9.0)
    assert detector.is_available(9.5)


def _noticed_after(detector: PhiAccrualDetector, last: float) -> float:
    """How long a silence that starts at `last` takes to be noticed."""
    return next(
        tenths / 10
        for tenths in range(10_000)
        if not detector.is_available(last + tenths / 10)
    )


@pytest.mark.parametrize("outage", [4.5, 60.0, 600.0])
def test_phi_accrual_does_not_learn_an_outage_as_the_rhythm(outage: float):
    steady, healed = _phi_detector(pause=3.0), _phi_detector(pause=3.0)
    now = 0.0
    for _ in range(50):
        now += 1.0
        steady.heartbeat(now)
        healed.heartbeat(now)

    healed.heartbeat(now + outage)

    assert healed.is_available(now + outage)
    assert _noticed_after(healed, now + outage) == _noticed_after(steady, now)


def test_phi_accrual_learns_a_rhythm_that_slows_within_the_pause():
    detector = _phi_detector(pause=3.0)
    now = 0.0
    for _ in range(50):
        now += 1.0
        detector.heartbeat(now)
    before = _noticed_after(detector, now)

    for _ in range(200):
        now += 3.0
        detector.heartbeat(now)

    assert _noticed_after(detector, now) > before + 1.5


async def test_one_node_decides_alone_and_says_so(alpha):
    decision = await DownAlone().decide(alpha.address)

    assert decision.down
    assert "alone" in decision.detail


async def test_a_partition_makes_both_sides_give_up_on_the_other():
    with assert_no_leaked_tasks():
        async with two_nodes() as nodes:
            seen: list[str] = []
            ticks: list[int] = []
            here: list[PeerUnreachable] = []
            there: list[PeerUnreachable] = []
            nodes.alpha.events.subscribe(PeerUnreachable, here.append)
            nodes.beta.events.subscribe(PeerUnreachable, there.append)

            worker = nodes.beta.spawn(counting(ticks), "worker")
            remote = await nodes.alpha.resolve(uri(nodes.beta, worker), expect=Tick)
            nodes.alpha.spawn(watching(remote, seen), "watcher")
            remote.tell(Tick(n=1))
            await eventually(lambda: ticks == [1])

            # Both nodes are alive and neither can hear the other. Both will
            # conclude the other is gone, and both will be locally correct.
            nodes.partition()

            await eventually(lambda: seen == [f"terminated {worker.path}"], within=5.0)
            await eventually(lambda: bool(here) and bool(there), within=5.0)
            assert here[0].quarantined
            assert endpoint(nodes.alpha).quarantined == (nodes.beta.address,)
            assert endpoint(nodes.alpha).associations == ()
            # The actor the watcher was told about is running the whole time.
            # That is the false positive, stated as the documented behaviour
            # rather than as a bug, because one node cannot do better.
            assert nodes.beta.refs.lookup(worker.path) is not None


async def test_sending_to_a_quarantined_peer_dead_letters_and_dials_nothing():
    with assert_no_leaked_tasks():
        async with two_nodes() as nodes:
            letters: list[DeadLetter] = []
            nodes.alpha.dead_letters.subscribe(letters.append)
            ticks: list[int] = []
            worker = nodes.beta.spawn(counting(ticks), "worker")
            remote = await nodes.alpha.resolve(uri(nodes.beta, worker), expect=Tick)
            remote.tell(Tick(n=1))
            await eventually(lambda: ticks == [1])

            nodes.partition()
            await eventually(
                lambda: endpoint(nodes.alpha).quarantined != (), within=5.0
            )
            nodes.heal()
            letters.clear()

            remote.tell(Tick(n=2))

            await eventually(lambda: bool(letters))
            assert letters[0].reason == DeadLetterReason.QUARANTINED
            assert letters[0].peer == str(nodes.beta.address)
            # Healing the network re-associates nothing. Watchers were already
            # told that actors over there are gone, so a link coming quietly
            # back would leave the two nodes believing different things.
            await eventually(lambda: endpoint(nodes.alpha).associations == ())
            assert ticks == [1]


async def test_reconnect_is_what_repairs_a_quarantine():
    with assert_no_leaked_tasks():
        async with two_nodes() as nodes:
            ticks: list[int] = []
            worker = nodes.beta.spawn(counting(ticks), "worker")
            remote = await nodes.alpha.resolve(uri(nodes.beta, worker), expect=Tick)
            remote.tell(Tick(n=1))
            await eventually(lambda: ticks == [1])

            nodes.partition()
            await eventually(
                lambda: (
                    endpoint(nodes.alpha).quarantined != ()
                    and endpoint(nodes.beta).quarantined != ()
                ),
                within=5.0,
            )
            nodes.heal()

            # Both sides gave up, so both have to relent. Beta says it is
            # willing to be dialled again and alpha does the dialling.
            assert endpoint(nodes.beta).clear_quarantine(nodes.alpha.address)
            await endpoint(nodes.alpha).reconnect(nodes.beta.address)

            assert endpoint(nodes.alpha).quarantined == ()
            # Refs held across a quarantine address a session that is over, so
            # the ref is resolved again rather than reused.
            again = await nodes.alpha.resolve(uri(nodes.beta, worker), expect=Tick)
            again.tell(Tick(n=2))
            await eventually(lambda: ticks == [1, 2])


async def test_reconnect_to_a_peer_that_still_refuses_says_so():
    # The other side of a partition quarantined this one too, and has not
    # relented. Its refusal reaches the dialler before any welcome, so
    # `reconnect` raises instead of returning on a link about to be closed.
    with assert_no_leaked_tasks():
        async with two_nodes() as nodes:
            ticks: list[int] = []
            worker = nodes.beta.spawn(counting(ticks), "worker")
            remote = await nodes.alpha.resolve(uri(nodes.beta, worker), expect=Tick)
            remote.tell(Tick(n=1))
            await eventually(lambda: ticks == [1])

            nodes.partition()
            await eventually(
                lambda: (
                    endpoint(nodes.alpha).quarantined != ()
                    and endpoint(nodes.beta).quarantined != ()
                ),
                within=5.0,
            )
            nodes.heal()

            with pytest.raises(HandshakeError, match="refused this system"):
                await endpoint(nodes.alpha).reconnect(nodes.beta.address)


async def test_reconnect_to_a_peer_that_is_not_there_says_so():
    with assert_no_leaked_tasks():
        async with two_nodes() as nodes:
            address = nodes.beta.address
            await nodes.beta.terminate()

            with pytest.raises(HandshakeError, match="did not come up"):
                await endpoint(nodes.alpha).reconnect(address)


async def test_reconnect_refuses_once_the_system_is_shutting_down():
    with assert_no_leaked_tasks():
        async with two_nodes() as nodes:
            address = nodes.beta.address
            await nodes.alpha.terminate()

            with pytest.raises(ActorSystemTerminating, match="shutting down"):
                await endpoint(nodes.alpha).reconnect(address)


async def test_a_peer_that_comes_back_as_a_new_incarnation_replaces_the_old(alpha):
    seen: list[str] = []
    letters: list[DeadLetter] = []
    events: list[PeerUnreachable] = []
    alpha.dead_letters.subscribe(letters.append)
    alpha.events.subscribe(PeerUnreachable, events.append)

    first = await dial(alpha, uid=1)
    try:
        await eventually(lambda: alpha.remote.associations == (GHOST,))
        # A ref on the peer, watched from here. The peer never has to answer:
        # what is being tested is what happens to the watch when the peer
        # underneath it turns out to be a different process.
        remote = await alpha.resolve(f"{GHOST}/user/worker#1", expect=Tick)
        alpha.spawn(watching(remote, seen), "watcher")

        second = await dial(alpha, uid=2)
        try:
            # The uid is the whole of the evidence. Same address, same port,
            # different process, so every ref held against the old one names
            # a stranger and its watchers are told so.
            await eventually(lambda: seen == ["terminated tapio://ghost/user/worker#1"])
            await eventually(lambda: bool(events))
            assert not events[0].quarantined
            # Known exactly, rather than guessed at from silence, so the
            # address is not frozen and the new incarnation is talked to.
            assert alpha.remote.quarantined == ()
            await eventually(lambda: alpha.remote.associations == (GHOST,))
        finally:
            await second.close()
    finally:
        await first.close()


@pytest.mark.parametrize("uid", [1, 2])
async def test_a_replaced_link_is_reported_over_before_its_replacement_is_up(uid: int):
    # A write to the old link is parked, so the old association's actor stops
    # long after the peer has dialled again. Reported then, the news would
    # come after the new link's own, and would never be taken back.
    with assert_no_leaked_tasks():
        alpha = ActorSystem(
            "alpha",
            remoting(
                unreachable_after=timedelta(seconds=1),
                handshake_timeout=timedelta(milliseconds=500),
                heartbeat_interval=timedelta(seconds=30),
            ),
        )
        remote = endpoint(alpha)
        parked = asyncio.Event()
        remote.set_link_filter(stalled_writes(parked=parked))
        first = await dial(alpha, uid=1)
        try:
            await eventually(lambda: remote.associations == (GHOST,))
            old = remote.association_for(GHOST)
            seen: list[str] = []
            events: list[tuple[str, int]] = []
            letters: list[DeadLetter] = []
            alpha.dead_letters.subscribe(letters.append)
            alpha.events.subscribe(
                PeerUnreachable, lambda event: events.append(("lost", event.uid))
            )
            alpha.events.subscribe(
                PeerReachable, lambda event: events.append(("found", event.uid))
            )
            worker = await alpha.resolve(f"{GHOST}/user/worker#1", expect=Tick)
            watcher = alpha.spawn(watching(worker, seen), "watcher")
            await parked.wait()
            worker.tell(Tick(n=1))
            remote.set_link_filter(None)

            second = await dial(alpha, uid=uid)
            try:
                await eventually(lambda: ("found", uid) in events)
                assert events == [("lost", 1), ("found", uid)]
                await eventually(lambda: seen == [f"terminated {worker.path}"])
                assert letters == []
                watcher.tell(Tick(n=-1))

                # The old actor stops at last. It has nothing left to say.
                await eventually(lambda: len(letters) == 1, within=3.0)
                await asyncio.sleep(0.05)
                assert events == [("lost", 1), ("found", uid)]
                assert seen == [f"terminated {worker.path}", "unwatched"]
                current = remote.association_for(GHOST)
                assert current is not None
                assert current is not old
                assert current.is_connected
            finally:
                await second.close()
        finally:
            await first.close()
            await alpha.terminate()


async def test_a_send_made_on_hearing_that_a_link_is_over_uses_the_replacement(alpha):
    remote = endpoint(alpha)
    first = await dial(alpha, uid=1)
    try:
        await eventually(lambda: remote.associations == (GHOST,))
        worker = await alpha.resolve(f"{GHOST}/user/worker#1", expect=Tick)
        letters: list[DeadLetter] = []
        alpha.dead_letters.subscribe(letters.append)
        alpha.events.subscribe(PeerUnreachable, lambda _: worker.tell(Tick(n=7)))

        second = await dial(alpha, uid=2)
        try:
            # A second association would dial the ghost's address, where
            # nothing listens, and lose the message.
            frame = await asyncio.wait_for(second.read_frame(), 2.0)
            assert b"worker" in frame
            assert letters == []
        finally:
            await second.close()
    finally:
        await first.close()


async def test_a_peer_dialling_in_while_quarantined_is_refused():
    with assert_no_leaked_tasks():
        async with two_nodes() as nodes:
            ticks: list[int] = []
            answers: list[int] = []
            worker = nodes.beta.spawn(counting(ticks), "worker")
            listener = nodes.alpha.spawn(counting(answers), "listener")
            remote = await nodes.alpha.resolve(uri(nodes.beta, worker), expect=Tick)
            remote.tell(Tick(n=1))
            await eventually(lambda: ticks == [1])

            nodes.partition()
            await eventually(
                lambda: endpoint(nodes.alpha).quarantined != (), within=5.0
            )
            await eventually(
                lambda: endpoint(nodes.beta).associations == (), within=5.0
            )
            nodes.heal()

            # Beta gave up too, so it dials afresh. Alpha refuses the link
            # rather than letting the peer decide that the quarantine is over.
            back = await nodes.beta.resolve(uri(nodes.alpha, listener), expect=Tick)
            back.tell(Tick(n=9))

            await eventually(lambda: endpoint(nodes.alpha).associations == ())
            assert answers == []
