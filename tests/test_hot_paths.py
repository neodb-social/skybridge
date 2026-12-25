"""Work the delivery, inbox and ingest hot paths must not repeat."""

from __future__ import annotations

import asyncio
from contextlib import nullcontext
from dataclasses import replace

import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from skybridge import telemetry
from skybridge.activitypub import delivery, inbox
from skybridge.activitypub.delivery import DeliveryWorker, fanout
from skybridge.atproto import identity
from skybridge.config import set_settings
from skybridge.crypto import derive_public_pem, load_private_key
from skybridge.db import get_engine, session_scope
from skybridge.models import Follow
from skybridge.pipeline import process_event
from sqlalchemy import event

DID = "did:plc:hotpath"


# --- signing keys --------------------------------------------------------- #


def _key_with_a_composite_prime() -> str:
    """An RSA key whose numbers agree with each other but whose p = a * b."""
    small = rsa.generate_private_key(public_exponent=65537, key_size=1024).private_numbers()
    q = rsa.generate_private_key(public_exponent=65537, key_size=2048).private_numbers().q
    p = small.p * small.q
    d = pow(65537, -1, (p - 1) * (q - 1))
    numbers = rsa.RSAPrivateNumbers(
        p=p,
        q=q,
        d=d,
        dmp1=rsa.rsa_crt_dmp1(d, p),
        dmq1=rsa.rsa_crt_dmq1(d, q),
        iqmp=rsa.rsa_crt_iqmp(p, q),
        public_numbers=rsa.RSAPublicNumbers(65537, p * q),
    )
    return (
        numbers.private_key(unsafe_skip_rsa_key_validation=True)
        .private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
        .decode()
    )


def test_only_the_operators_key_is_validated():
    """Signing skips the slow check; the startup path for the relay key, the
    one key this server did not generate, must still make it."""
    bad = _key_with_a_composite_prime()
    load_private_key(bad)
    with pytest.raises(ValueError):
        derive_public_pem(bad)


# --- fetching remote actors ----------------------------------------------- #


@pytest.mark.parametrize("shared", [True, False])
def test_actor_fetches_share_a_connection_but_no_cookies(settings, shared):
    set_settings(replace(settings, scheme="http"))  # allows a loopback peer
    connections = 0
    requests: list[bytes] = []

    async def serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        nonlocal connections
        connections += 1
        try:
            while True:
                requests.append(await reader.readuntil(b"\r\n\r\n"))
                writer.write(
                    b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
                    b"Set-Cookie: a=b; Path=/\r\nContent-Length: 2\r\n\r\n{}"
                )
                await writer.drain()
        except asyncio.IncompleteReadError:
            pass
        finally:
            writer.close()

    async def go() -> None:
        server = await asyncio.start_server(serve, "127.0.0.1", 0)
        url = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/actor"
        async with inbox.shared_client() if shared else nullcontext():
            assert await inbox.fetch_actor(url) == {}
            assert await inbox.fetch_actor(url) == {}
        server.close()

    asyncio.run(go())
    assert inbox._client is None
    assert connections == (1 if shared else 2)
    assert len(requests) == 2
    assert not any(b"cookie:" in request.lower() for request in requests)


# --- fanout --------------------------------------------------------------- #


def test_a_fanout_encodes_its_activity_once(settings, monkeypatch):
    identity.ensure_actor(DID, allow_network=False)
    with session_scope() as session:
        for n in range(3):
            session.add(
                Follow(
                    follower_actor_id=f"https://peer{n}.example/u",
                    follower_inbox=f"https://peer{n}.example/inbox",
                    local_did=DID,
                    state="accepted",
                )
            )
    calls = []
    encode = delivery._encode
    monkeypatch.setattr(delivery, "_encode", lambda a: calls.append(a) or encode(a))
    activity = {"type": "Update", "id": "https://bridge.test/a"}

    async def go() -> list[bytes]:
        worker = DeliveryWorker()
        await fanout(worker, record_uri="at://x/y/z", did=DID, activity=activity)
        return [worker.queue.get_nowait().body for _ in range(worker.queue.qsize())]

    assert asyncio.run(go()) == [encode(activity)] * 3
    assert len(calls) == 1


# --- network-wide events -------------------------------------------------- #


def _statements(monkeypatch, evt: dict) -> tuple[int, list]:
    ticks: list = []
    monkeypatch.setattr(telemetry, "record_ingested", lambda *args: ticks.append(args))
    count = 0

    def _count(*_args) -> None:
        nonlocal count
        count += 1

    engine = get_engine()
    event.listen(engine, "before_cursor_execute", _count)
    try:
        assert asyncio.run(process_event(evt, allow_network=False)) is None
    finally:
        event.remove(engine, "before_cursor_execute", _count)
    return count, ticks


def test_a_strangers_declaration_stops_early_but_is_counted(monkeypatch):
    collection = "app.bsky.actor.contentVisibilityDeclaration"
    evt = {
        "kind": "commit",
        "did": "did:plc:stranger",
        "seq": 7,
        "collection": collection,
        "operation": "create",
        "rkey": "self",
        "record": {identity.HIDE_FIELD: True},
    }
    count, ticks = _statements(monkeypatch, evt)
    assert count == 2  # opted out? bridged?
    assert ticks == [(collection, "create")]


def test_a_strangers_handle_change_costs_one_lookup(monkeypatch):
    evt = {
        "kind": "identity",
        "did": "did:plc:stranger",
        "identity": {"did": "did:plc:stranger", "handle": "stranger.test"},
    }
    count, ticks = _statements(monkeypatch, evt)
    assert count == 1
    assert ticks == []
