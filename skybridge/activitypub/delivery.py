"""Outbound delivery: signed POSTs, fanout, and a retry/backoff worker.

Two delivery paths (see the pipeline):

* **direct path** — each bridged author signs and delivers its own
  ``Create``/``Update``/``Delete`` to that author's followers' inboxes.
* **relay path** — the same author-signed activity also goes to every
  accepted relay inbox (external relays we subscribe to as a client; see
  :mod:`skybridge.activitypub.relays`), with no ``Announce`` wrapper.

Delivery is in-process and best-effort: failures are logged to the ``delivery``
table and retried with exponential backoff, never blocking ingestion.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
import uuid
from collections import deque
from dataclasses import dataclass, field
from typing import Any

import httpx
from sqlalchemy import select

from skybridge.activitypub.actors import get_relay_keys
from skybridge.config import get_settings
from skybridge.crypto import create_ld_signature, sign_request
from skybridge.db import session_scope
from skybridge.models import BridgedActor, Delivery, Follow, Relay, utcnow

log = logging.getLogger("skybridge.delivery")

# httpx's own limits, except that an idle connection is kept for a minute
# rather than 5 s: relays get every activity, often more than 5 s apart, and
# each new connection costs a TLS handshake.
_LIMITS = httpx.Limits(max_connections=100, max_keepalive_connections=20, keepalive_expiry=60.0)


@dataclass
class Task:
    record_uri: str
    target_inbox: str
    key_id: str
    private_pem: str
    activity: dict[str, Any]
    attempt: int = 0
    # ``activity`` as sent. A fanout passes one copy to all its tasks, and
    # retries reuse it.
    body: bytes = b""

    def __post_init__(self) -> None:
        self.body = self.body or _encode(self.activity)


def _encode(activity: dict[str, Any]) -> bytes:
    return json.dumps(activity).encode()


@dataclass
class DeliveryWorker:
    """In-process async delivery queue with bounded exponential-backoff retry."""

    queue: asyncio.Queue[Task] = field(default_factory=asyncio.Queue)
    _task: asyncio.Task | None = None
    _stopping: bool = False
    # Strong refs to in-flight retry timers so they aren't GC'd mid-flight.
    _pending: set[asyncio.Task] = field(default_factory=set)

    def start(self) -> None:
        if self._task is None:
            self._task = asyncio.create_task(self._run(), name="delivery-worker")

    async def stop(self) -> None:
        self._stopping = True
        if self._task is not None:
            await self.queue.join()
            self._task.cancel()
            self._task = None

    async def drain(self) -> None:
        """Wait until the queue is empty AND every backoff retry has run.

        ``stop()`` alone abandons scheduled retries (``_stopping`` makes
        ``_requeue_after`` drop its task), which is fine for long-running
        processes but loses first-attempt failures in one-shot runs. One-shot
        callers whose deliveries must not be silently dropped drain first,
        then stop. Terminates because retries are bounded by the
        ``retry_backoff`` schedule. A worker that was never started has no
        consumer — nothing can drain, so this returns immediately.
        """
        if self._task is None:
            return
        while True:
            await self.queue.join()
            pending = list(self._pending)
            if not pending:
                return
            await asyncio.gather(*pending, return_exceptions=True)

    async def enqueue(self, task: Task) -> None:
        await self.queue.put(task)

    async def _run(self) -> None:
        async with httpx.AsyncClient(timeout=15.0, limits=_LIMITS) as client:
            while True:
                task = await self.queue.get()
                try:
                    await self._deliver(client, task)
                except Exception:  # never let the worker die
                    log.exception("delivery task crashed")
                finally:
                    self.queue.task_done()

    async def _deliver(self, client: httpx.AsyncClient, task: Task) -> None:
        settings = get_settings()
        ok, code = await post_signed(
            client,
            inbox=task.target_inbox,
            key_id=task.key_id,
            private_pem=task.private_pem,
            body=task.body,
        )
        _record_attempt(task, status="sent" if ok else "failed", code=code)
        # One retry per backoff entry: attempt N (0-based) failing schedules
        # retry N after retry_backoff[N], so the last entry is used too.
        if ok or task.attempt >= len(settings.retry_backoff):
            return
        delay = settings.retry_backoff[task.attempt]
        task.attempt += 1
        retry = asyncio.create_task(self._requeue_after(delay, task))
        self._pending.add(retry)
        retry.add_done_callback(self._pending.discard)

    async def _requeue_after(self, delay: int, task: Task) -> None:
        await asyncio.sleep(delay)
        if not self._stopping:
            await self.queue.put(task)


async def post_signed(
    client: httpx.AsyncClient,
    *,
    inbox: str,
    key_id: str,
    private_pem: str,
    body: bytes,
) -> tuple[bool, int | None]:
    """POST a signed activity to an inbox. Returns ``(ok, status_code)``."""
    headers = sign_request(
        private_pem=private_pem,
        key_id=key_id,
        method="POST",
        url=inbox,
        body=body,
    )
    headers["Accept"] = "application/activity+json"
    headers["User-Agent"] = get_settings().user_agent
    try:
        resp = await client.post(inbox, content=body, headers=headers)
        return (200 <= resp.status_code < 300, resp.status_code)
    except httpx.HTTPError as exc:
        log.warning("delivery to %s failed: %s", inbox, exc)
        return (False, None)


def _record_attempt(task: Task, *, status: str, code: int | None) -> None:
    with session_scope() as session:
        row = session.scalar(
            select(Delivery).where(
                Delivery.record_uri == task.record_uri,
                Delivery.target_inbox == task.target_inbox,
            )
        )
        if row is None:
            row = Delivery(
                record_uri=task.record_uri,
                target_inbox=task.target_inbox,
                activity_type=task.activity.get("type", "Activity"),
            )
            session.add(row)
        row.status = status
        row.attempts = task.attempt + 1
        row.response_code = code
        row.last_attempt = utcnow()


def _dedup_inboxes(targets: list[tuple[str, str | None]]) -> list[str]:
    """Collapse (inbox, shared_inbox) pairs, preferring shared inboxes."""
    seen: set[str] = set()
    out: list[str] = []
    for inbox, shared in targets:
        chosen = shared or inbox
        if chosen and chosen not in seen:
            seen.add(chosen)
            out.append(chosen)
    return out


def relay_inboxes() -> list[str]:
    """Accepted relay inboxes, intersected with the currently configured set.

    Defense-in-depth: a stale or resurrected ``accepted`` row can't receive
    traffic once its inbox is no longer in ``SKYBRIDGE_RELAYS``.
    """
    configured = set(get_settings().relays)
    with session_scope() as session:
        accepted = session.scalars(select(Relay.inbox).where(Relay.state == "accepted"))
        return [inbox for inbox in accepted if inbox in configured]


# Relay throttle: per author DID, the times of the Creates relayed in the last
# hour. In memory only, so it resets on restart and each process (serve, the
# ingest CLI) keeps its own; an approximate limit is all it needs to be.
_RELAY_WINDOW = 3600.0
_relayed_creates: dict[str, deque[float]] = {}
_last_sweep: float | None = None
_clock = time.monotonic


def reset_relay_throttle() -> None:
    global _last_sweep
    _relayed_creates.clear()
    _last_sweep = None


def _sweep_relayed_creates(now: float) -> None:
    """Drop DIDs with no relayed Create in the last hour, at most once an hour.

    Otherwise an author's entry is only pruned when that author posts again,
    and the dict grows with every author ever seen in a long-running process.
    """
    global _last_sweep
    if _last_sweep is not None and now - _last_sweep < _RELAY_WINDOW:
        return
    _last_sweep = now
    for did in [d for d, times in _relayed_creates.items() if now - times[-1] >= _RELAY_WINDOW]:
        del _relayed_creates[did]


def _relay_create_allowed(did: str) -> bool:
    """Take a slot for one more relayed ``Create`` by ``did``, if one is free.

    ``SKYBRIDGE_RELAY_CREATES_PER_HOUR`` caps the slots per sliding hour (0 =
    no cap). Each DID holds at most that many timestamps, and only DIDs that
    relayed a Create within the last hour or so are kept.
    """
    limit = get_settings().relay_creates_per_hour
    if limit <= 0:
        return True
    now = _clock()
    _sweep_relayed_creates(now)
    times = _relayed_creates.setdefault(did, deque())
    while times and now - times[0] >= _RELAY_WINDOW:
        times.popleft()
    if len(times) >= limit:
        return False
    times.append(now)
    return True


def follower_targets(local_did: str) -> list[str]:
    with session_scope() as session:
        rows = session.execute(
            select(Follow.follower_inbox, Follow.follower_shared_inbox).where(
                Follow.local_did == local_did, Follow.state == "accepted"
            )
        ).all()
    return _dedup_inboxes([(r[0], r[1]) for r in rows])


def _author_key(did: str) -> tuple[str, str] | None:
    """``(private_pem, key_id)`` for a bridged author, or ``None`` if unknown."""
    with session_scope() as session:
        actor_row = session.get(BridgedActor, did)
        if actor_row is None:
            return None
        key_id = f"{get_settings().actor_id(actor_row.handle)}#main-key"
        return actor_row.private_key_pem, key_id


async def _deliver_direct(
    worker: DeliveryWorker,
    *,
    record_uri: str,
    did: str,
    activity: dict[str, Any],
    key: tuple[str, str] | None = None,
) -> int:
    """Direct path: the bridged author delivers ``activity`` to its own followers.

    ``key`` is the ``(private_pem, key_id)`` pair for ``did``, when the caller
    already resolved it (e.g. :func:`fanout`); otherwise it's looked up here.
    """
    count = 0
    follower_inboxes = follower_targets(did)
    if follower_inboxes:
        if key is None:
            key = _author_key(did)
        if key is not None:
            priv, key_id = key
            body = _encode(activity)
            for inbox in follower_inboxes:
                await worker.enqueue(Task(record_uri, inbox, key_id, priv, activity, body=body))
                count += 1
    return count


async def fanout(
    worker: DeliveryWorker,
    *,
    record_uri: str,
    did: str,
    activity: dict[str, Any],
) -> int:
    """Enqueue the author-signed activity to accepted relays + the author's
    followers. Returns the number of delivery tasks enqueued.
    """
    # Resolved once up front and threaded through both paths below, so an
    # unknown author is a single query and skips both paths gracefully.
    key = _author_key(did)
    if key is None:
        return 0
    priv, key_id = key

    count = 0

    # Relay path: the same author-signed activity, no Announce wrapper. The
    # relay re-signs its onward HTTP delivery with its own key, so recipients
    # can only authenticate the author through an embedded LD signature —
    # NeoDB's inbox 401s relayed activities without one. Signed on a copy so
    # the direct path and the caller's dict keep the exact unsigned form they
    # had before this feature; an unsigned relay delivery is a guaranteed
    # rejection, so a signing failure skips the relay path rather than burn
    # the whole retry schedule on it. Signing is CPU-bound (URDNA2015
    # normalization), hence the thread.
    #
    # A Create over the author's hourly relay allowance is not relayed: the
    # Note stays fetchable by URL and still goes to the author's followers.
    # Only Creates count; Updates and Deletes always go through.
    inboxes = relay_inboxes()
    if inboxes and activity.get("type") == "Create" and not _relay_create_allowed(did):
        log.info("relay throttle: not relaying Create %s by %s", record_uri, did)
        inboxes = []
    if inboxes:
        try:
            signature = await asyncio.to_thread(
                create_ld_signature, activity, private_pem=priv, key_id=key_id
            )
        except Exception:
            log.exception("LD signing failed for %s; skipping relay path", record_uri)
        else:
            signed = {**activity, "signature": signature}
            body = _encode(signed)
            for inbox in inboxes:
                await worker.enqueue(Task(record_uri, inbox, key_id, priv, signed, body=body))
                count += 1

    # Direct path: the bridged author delivers to its own followers.
    count += await _deliver_direct(
        worker, record_uri=record_uri, did=did, activity=activity, key=key
    )

    return count


async def fanout_actor_update(
    worker: DeliveryWorker,
    *,
    did: str,
    activity: dict[str, Any],
) -> int:
    """Direct-deliver an actor ``Update`` to just that author's followers.

    Profile updates are never forwarded to configured relays (that's the
    ``fanout`` relay path, for per-work content) — this is just a direct
    refresh of the actor document itself.
    """
    return await _deliver_direct(worker, record_uri=activity["id"], did=did, activity=activity)


async def forward_to_relays(
    worker: DeliveryWorker, *, record_uri: str, activity: dict[str, Any]
) -> int:
    """Wrap ``activity`` in an ``Announce`` by the service actor and enqueue it
    to every accepted relay, signed by the service actor.

    neodb-relay only redistributes ``Create``/``Update``/``Delete``/``Move``
    and ``Announce`` addressed to ``as:Public`` (it ignores ``Like``
    entirely), so a forwarded ``Like`` is embedded as the ``Announce``'s
    ``object`` rather than sent raw. This also fixes a signer/actor mismatch:
    the ``Announce`` actor is the service actor that signs it, whereas the raw
    activity's own actor is the remote peer that authored it.
    """
    inboxes = relay_inboxes()
    if not inboxes:
        return 0
    settings = get_settings()
    priv, _ = get_relay_keys()
    key_id = f"{settings.relay_actor_id}#main-key"
    announce = {
        "@context": "https://www.w3.org/ns/activitystreams",
        "id": f"{settings.relay_actor_id}/activities/{uuid.uuid4()}",
        "type": "Announce",
        "actor": settings.relay_actor_id,
        "to": ["https://www.w3.org/ns/activitystreams#Public"],
        "object": activity,
    }
    body = _encode(announce)
    for inbox in inboxes:
        await worker.enqueue(Task(record_uri, inbox, key_id, priv, announce, body=body))
    return len(inboxes)
