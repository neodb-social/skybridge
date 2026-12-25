"""Inbox handling: per-user follows, relay Accept/Reject, and Like storage.

* A **remote user** Follows a bridged ``Person`` actor → we store a
  :class:`Follow` and reply ``Accept``; thereafter that author's activities are
  delivered to the follower's inbox. Works whether the Follow lands on that
  user's own inbox or the shared ``/inbox`` (Person actors advertise
  ``sharedInbox=/inbox``).
* A Follow of the service actor / ``as:Public`` (anything not resolving to a
  bridged Person) gets a polite ``Reject``: this server doesn't relay for
  other instances — see :mod:`skybridge.activitypub.relays` for the
  client-role subscription we maintain to *external* relays instead.
* ``Accept``/``Reject`` of one of our own relay subscriptions is dispatched to
  :mod:`skybridge.activitypub.relays`.
* ``Like`` (and its ``Undo``) on one of our local posts is stored in
  :class:`Like` for dedup and forwarded, signed by the service actor, to every
  accepted relay.

Activities we *act on* (``Follow``, ``Undo``, ``Accept``, ``Reject``,
``Like``) must arrive with a valid draft-cavage HTTP signature whose key is
owned by the activity's ``actor`` — see :func:`authenticate`, which the HTTP
layer runs before :func:`handle_inbox`. Everything else (``Create``,
``Announce``, a relay forwarding someone else's post under its own key, …) is
acknowledged unread, so it needs no proof of origin.

Every remote URL taken from an inbound document — the actor to fetch, the
inbox to answer at — must be a public https URL (see :func:`_fetchable`), so
an unauthenticated POST cannot point this server at an internal host.
"""

from __future__ import annotations

import json
import logging
import time
import uuid
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from http.cookiejar import CookieJar, DefaultCookiePolicy
from typing import Any
from urllib.parse import urldefrag, urljoin

import httpx
from sqlalchemy import delete, select

from skybridge.activitypub import objects, relays
from skybridge.activitypub.actors import RELAY_DID, get_relay_keys
from skybridge.activitypub.delivery import DeliveryWorker, Task, forward_to_relays, post_signed
from skybridge.atproto import auth, identity
from skybridge.config import get_settings
from skybridge.crypto import parse_signature_header, verify_request
from skybridge.db import session_scope
from skybridge.models import BridgedActor, Follow, Like, Record

log = logging.getLogger("skybridge.inbox")


# Redirects followed when fetching a remote document, each one re-vetted.
_MAX_REDIRECTS = 3


def _fetchable(url: Any) -> bool:
    """May this server send a request to ``url``?

    Public https only. A deployment that is itself plain http is a local
    development one (see ``oauth.client_id``), whose peers sit on loopback,
    so there http is allowed too.
    """
    if not isinstance(url, str) or not url:
        return False
    if auth.is_public_https_url(url):
        return True
    return get_settings().scheme == "http" and url.startswith("http://")


# The server's client for remote documents, open for the app's lifetime (see
# shared_client). Building one parses the CA bundle on the event loop, and a
# new one per fetch also means a new TLS handshake per fetch.
_client: httpx.AsyncClient | None = None


def _new_client() -> httpx.AsyncClient:
    # Redirects are followed by hand (see fetch_actor). Cookies are refused:
    # one fetch must not carry state from an earlier one to the same host.
    return httpx.AsyncClient(
        timeout=10.0,
        follow_redirects=False,
        cookies=CookieJar(policy=DefaultCookiePolicy(allowed_domains=[])),
    )


@asynccontextmanager
async def shared_client() -> AsyncGenerator[None]:
    """Keep one client open for every :func:`fetch_actor` in this block."""
    global _client
    async with _new_client() as client:
        _client = client
        try:
            yield
        finally:
            _client = None


@asynccontextmanager
async def _fetch_client() -> AsyncGenerator[httpx.AsyncClient]:
    """The shared client, or a throwaway one outside the server."""
    if _client is not None:
        yield _client
        return
    async with _new_client() as client:
        yield client


async def fetch_actor(actor_id: str) -> dict[str, Any] | None:
    """The remote actor (or key) document at ``actor_id``, or ``None``.

    Redirects are followed by hand so each hop is vetted like the first URL:
    a public actor URL that 302s to an internal one is refused.
    """
    if not _fetchable(actor_id):
        log.warning("refusing to fetch non-public actor URL %r", actor_id)
        return None
    headers = {
        "Accept": "application/activity+json",
        "User-Agent": get_settings().user_agent,
    }
    url = actor_id
    try:
        async with _fetch_client() as client:
            for _ in range(_MAX_REDIRECTS + 1):
                resp = await client.get(url, headers=headers)
                if resp.is_redirect:
                    url = urljoin(url, resp.headers.get("location", ""))
                    if not _fetchable(url):
                        log.warning("refusing redirect to non-public URL %r", url)
                        return None
                    continue
                if resp.status_code == 200:
                    doc = resp.json()
                    return doc if isinstance(doc, dict) else None
                break
    except (httpx.HTTPError, json.JSONDecodeError):
        log.warning("could not fetch remote actor %s", actor_id)
    return None


def _inboxes(actor_doc: dict[str, Any]) -> tuple[str, str | None]:
    """``(inbox, sharedInbox)`` of a remote actor, each only if it is a URL
    this server may post to; an unusable inbox is ``""``/``None``."""
    inbox = actor_doc.get("inbox", "")
    endpoints = actor_doc.get("endpoints")
    shared = endpoints.get("sharedInbox") if isinstance(endpoints, dict) else None
    return (inbox if _fetchable(inbox) else "", shared if _fetchable(shared) else None)


# --------------------------------------------------------------------------- #
# Authentication: HTTP signatures on the activities we act on
# --------------------------------------------------------------------------- #
# Everything else is acknowledged and dropped by handle_inbox, so it needs no
# proof of origin — and demanding one would 401 the relays we subscribe to,
# which forward other servers' posts under their own key.
_AUTHENTICATED_TYPES = frozenset({"Follow", "Undo", "Accept", "Reject", "Like"})

# keyId -> (owner actor id, public PEM, expires_at). A Like-happy peer would
# otherwise cost one actor fetch per activity. Short-lived so a rotated key is
# picked up; a signature that fails against a cached key refetches once anyway.
_KEY_TTL = 3600.0
_KEYS_MAX = 4096

# How old a signature's Date may be. Mastodon's inbox allows 12 hours, and its
# delivery worker retries a failed POST for days with the ORIGINAL signature
# only inside that window, re-signing after it; a tighter bound here would
# 401 legitimate retries that Mastodon itself would still accept.
_MAX_SKEW_SECONDS = 12 * 3600
_keys: dict[str, tuple[str, str, float]] = {}


def needs_authentication(activity: dict[str, Any]) -> bool:
    return activity.get("type") in _AUTHENTICATED_TYPES


def _key_from_doc(doc: dict[str, Any], key_id: str) -> tuple[str, str] | None:
    """``(owner, public PEM)`` for ``key_id`` from an actor or key document."""
    key: Any = doc.get("publicKey")
    if isinstance(key, list):
        key = next((k for k in key if isinstance(k, dict) and k.get("id") == key_id), None)
    if not isinstance(key, dict):
        # A bare key document (the keyId dereferences to the key itself).
        key = doc if "publicKeyPem" in doc else None
    if not isinstance(key, dict):
        return None
    pem = key.get("publicKeyPem")
    owner = key.get("owner") or doc.get("id")
    if not isinstance(pem, str) or not isinstance(owner, str):
        return None
    return owner, pem


async def _public_key(key_id: str, *, refresh: bool = False) -> tuple[str, str] | None:
    now = time.time()
    cached = _keys.get(key_id)
    if cached is not None and not refresh and cached[2] > now:
        return cached[0], cached[1]
    doc = await fetch_actor(urldefrag(key_id).url)
    key = _key_from_doc(doc, key_id) if doc is not None else None
    if key is None:
        return None
    if len(_keys) >= _KEYS_MAX:
        _keys.clear()
    _keys[key_id] = (key[0], key[1], now + _KEY_TTL)
    return key


def reset_key_cache() -> None:
    """Forget fetched keys (tests)."""
    _keys.clear()


async def authenticate(
    activity: dict[str, Any],
    *,
    method: str,
    path: str,
    headers: dict[str, str],
    body: bytes,
) -> bool:
    """Is this request signed by a key owned by ``activity["actor"]``?

    The same check a Mastodon inbox makes: the ``Signature`` header's
    ``keyId`` is dereferenced, the key's ``owner`` must be the activity's
    actor, and the signature must verify over the request (including the
    body ``Digest``). A failure against a cached key refetches it once, so a
    peer that rotated its key is not locked out for the cache lifetime.
    """
    actor = activity.get("actor")
    if not isinstance(actor, str):
        return False
    lower = {k.lower(): v for k, v in headers.items()}
    params = parse_signature_header(lower.get("signature", ""))
    key_id = params.get("keyId")
    if not key_id or not _fetchable(key_id):
        return False
    for refresh in (False, True):
        key = await _public_key(key_id, refresh=refresh)
        if key is None:
            return False
        owner, pem = key
        if owner != actor:
            log.info("signature key %s is owned by %s, not activity actor %s", key_id, owner, actor)
            return False
        if verify_request(
            public_pem=pem,
            method=method,
            path=path,
            headers=headers,
            body=body,
            max_skew_seconds=_MAX_SKEW_SECONDS,
        ):
            return True
    return False


def _target_username(target_actor_id: str | None) -> str | None:
    """Extract the local username from a ``/users/<name>`` actor URL."""
    if not target_actor_id:
        return None
    settings = get_settings()
    prefix = settings.url("users/")
    if target_actor_id.startswith(prefix):
        return target_actor_id[len(prefix) :].split("/")[0]
    return None


def _person_handle_from_object(obj: Any) -> str | None:
    """Extract a local ``/users/<handle>`` handle from an activity ``object``.

    ``obj`` may be a bare actor-id string or a dict carrying an ``"id"``;
    returns ``None`` when it isn't a local per-user actor URL.
    """
    if isinstance(obj, dict):
        obj = obj.get("id")
    if not isinstance(obj, str):
        return None
    prefix = get_settings().url("users/")
    if not obj.startswith(prefix):
        return None
    return obj[len(prefix) :].split("/")[0] or None


def _bridged_author(handle: str | None) -> BridgedActor | None:
    """Look up a non-relay bridged author by handle (live or retired), or ``None``."""
    if not handle:
        return None
    with session_scope() as session:
        did = identity.did_for_ident(session, handle)
        if did is None or did == RELAY_DID:
            return None
        return session.get(BridgedActor, did)


def _local_post_record(object_id: str) -> Record | None:
    """Resolve a local ``.../users/<ident>/posts/<rkey>`` object id to its live Record."""
    prefix = get_settings().url("users/")
    if not object_id.startswith(prefix):
        return None
    ident, sep, rkey = object_id[len(prefix) :].partition("/posts/")
    if not sep or not ident or not rkey:
        return None
    record = objects._record_for(ident, rkey)
    if record is None or record.deleted_at is not None or record.ap_object_json is None:
        return None
    return record


async def handle_inbox(
    activity: dict[str, Any],
    *,
    target_actor_id: str | None = None,
    worker: DeliveryWorker | None = None,
) -> int:
    """Process an inbound activity. Returns an HTTP status code to reply with.

    ``target_actor_id`` is the actor whose inbox received it (``None`` for the
    shared inbox); it disambiguates a per-user Follow from one aimed at the
    service actor. ``worker``, when supplied, lets Like/Undo(Like) forward to
    configured relays, and lets the Follow Accept/Reject be enqueued instead
    of sent inline.
    """
    kind = activity.get("type")
    if kind == "Follow":
        return await _handle_follow(activity, target_actor_id, worker)
    if kind == "Undo":
        return await _handle_undo(activity, target_actor_id, worker)
    if kind == "Accept":
        return relays.handle_accept(activity)
    if kind == "Reject":
        return relays.handle_reject(activity)
    if kind == "Like":
        return await _handle_like(activity, worker)
    # Delete/Create/Update/Announce etc: nothing actionable inbound; ack.
    return 202


async def _handle_follow(
    activity: dict[str, Any], target_actor_id: str | None, worker: DeliveryWorker | None
) -> int:
    actor_id = activity.get("actor")
    if not isinstance(actor_id, str):
        return 400

    remote = await fetch_actor(actor_id)
    if remote is None:
        return 202  # accept-and-forget; we can't deliver a response without an inbox
    inbox, shared = _inboxes(remote)
    if not inbox:
        return 202  # no usable inbox to answer at, and none we would post to

    username = _target_username(target_actor_id)
    if username and username != get_settings().relay_username:
        return await _follow_person(username, actor_id, inbox, shared, activity, worker)

    # Delivered to the shared inbox: a Follow of a bridged Person still routes
    # there (Person actors advertise sharedInbox=/inbox). Reject only when the
    # object doesn't resolve to one (service actor / as:Public / anything else).
    obj_handle = _person_handle_from_object(activity.get("object"))
    author = _bridged_author(obj_handle)
    if author is not None and not author.opted_out:
        return await _follow_person(author.handle, actor_id, inbox, shared, activity, worker)

    # A Follow of the service actor / as:Public: we're a normal server now,
    # not a relay for other instances — politely decline.
    priv, _ = get_relay_keys()
    await _send_follow_response(
        kind="Reject",
        signer_actor=get_settings().relay_actor_id,
        private_pem=priv,
        follow=activity,
        inbox=inbox,
        worker=worker,
    )
    return 202


async def _follow_person(
    username: str,
    actor_id: str,
    inbox: str,
    shared: str | None,
    activity: dict[str, Any],
    worker: DeliveryWorker | None,
) -> int:
    with session_scope() as session:
        did = identity.did_for_ident(session, username)
        author = session.get(BridgedActor, did) if did and did != RELAY_DID else None
        if author is None:
            return 404
        if author.opted_out:
            # Same answer as GET /users/<handle>: the actor is Gone, and a
            # follower stored now would receive nothing but a stale Accept.
            return 410
        existing = session.scalar(
            select(Follow).where(
                Follow.local_did == author.did, Follow.follower_actor_id == actor_id
            )
        )
        if existing is None:
            session.add(
                Follow(
                    local_did=author.did,
                    follower_actor_id=actor_id,
                    follower_inbox=inbox,
                    follower_shared_inbox=shared,
                    state="accepted",
                )
            )
        else:
            existing.follower_inbox, existing.follower_shared_inbox = inbox, shared
            existing.state = "accepted"
        signer_id = get_settings().actor_id(author.handle)
        priv = author.private_key_pem
    await _send_follow_response(
        kind="Accept",
        signer_actor=signer_id,
        private_pem=priv,
        follow=activity,
        inbox=inbox,
        worker=worker,
    )
    return 202


async def _handle_undo(
    activity: dict[str, Any], target_actor_id: str | None, worker: DeliveryWorker | None
) -> int:
    obj = activity.get("object")
    actor_id = activity.get("actor")
    if not isinstance(actor_id, str):
        return 400

    username = _target_username(target_actor_id)
    if username == get_settings().relay_username:
        username = None
    # A bare-string object only counts as Undo(Follow) when it arrived at a
    # per-user inbox for a real bridged user (there's no embedded Follow to
    # otherwise identify it by); everywhere else a bare string is Undo(Like).
    is_bridged_target = username is not None and _bridged_author(username) is not None
    if (isinstance(obj, dict) and obj.get("type") == "Follow") or (
        is_bridged_target and isinstance(obj, str)
    ):
        return _handle_undo_follow(obj, actor_id, username)
    if isinstance(obj, dict) and obj.get("type") == "Like":
        return await _handle_undo_like(obj.get("id"), actor_id, activity, worker)
    if isinstance(obj, str):
        return await _handle_undo_like(obj, actor_id, activity, worker)
    return 202


def _handle_undo_follow(obj: Any, actor_id: str, username: str | None) -> int:
    """Delete a stored ``Follow`` row for an Undo(Follow).

    ``username`` is the target bridged user when the Undo arrived at that
    user's own inbox; at the shared inbox it's ``None`` and the target is
    instead resolved from the embedded Follow's own ``object`` (``obj`` is a
    bare Follow-id string in the per-user-inbox case, with nothing further to
    inspect).
    """
    if username is None and isinstance(obj, dict):
        username = _person_handle_from_object(obj.get("object"))
    author = _bridged_author(username)
    if author is not None:
        with session_scope() as session:
            session.execute(
                delete(Follow).where(
                    Follow.local_did == author.did,
                    Follow.follower_actor_id == actor_id,
                )
            )
    # An Undo(Follow) aimed at the service actor (formerly a relay subscriber
    # unsubscribing) is now a no-op: we no longer track service-actor followers.
    return 202


async def _handle_undo_like(
    like_id: Any, actor_id: str, activity: dict[str, Any], worker: DeliveryWorker | None
) -> int:
    if not isinstance(like_id, str):
        return 202
    with session_scope() as session:
        row = session.scalar(select(Like).where(Like.activity_id == like_id))
        if row is None or row.actor_id != actor_id:
            return 202  # unknown Like, or actor mismatch (no signature verification): no-op
        session.delete(row)
    if worker is not None:
        await forward_to_relays(worker, record_uri=activity.get("id") or like_id, activity=activity)
    return 202


async def _handle_like(activity: dict[str, Any], worker: DeliveryWorker | None) -> int:
    like_id = activity.get("id")
    actor_id = activity.get("actor")
    obj = activity.get("object")
    object_id = obj if isinstance(obj, str) else obj.get("id") if isinstance(obj, dict) else None
    if not isinstance(like_id, str) or not isinstance(actor_id, str):
        return 400
    if not isinstance(object_id, str):
        return 400
    record = _local_post_record(object_id)
    if record is None:
        return 202  # not a live local post: no-op

    # Canonicalize to the Note's own id: a Like may address the post via a
    # handle- or did-keyed URL alias, which would otherwise double-count.
    assert record.ap_object_json is not None  # guaranteed by _local_post_record
    canonical_id = json.loads(record.ap_object_json).get("id") or object_id

    with session_scope() as session:
        # Dedup on activity_id only: a forged Like must never be able to
        # shadow a victim's genuine later Like on the same post.
        dup = session.scalar(select(Like).where(Like.activity_id == like_id))
        if dup is not None:
            return 202
        session.add(
            Like(
                activity_id=like_id,
                actor_id=actor_id,
                object_id=canonical_id,
            )
        )

    if worker is not None:
        await forward_to_relays(worker, record_uri=like_id, activity=activity)
    return 202


async def _send_follow_response(
    *,
    kind: str,
    signer_actor: str,
    private_pem: str,
    follow: dict[str, Any],
    inbox: str,
    worker: DeliveryWorker | None = None,
) -> None:
    """Send an Accept/Reject for a Follow.

    Enqueued on the ``DeliveryWorker`` when one is available so a slow remote
    inbox can't stall the request that triggered it; falls back to an inline
    signed POST when no worker is running.
    """
    settings = get_settings()
    response = {
        "@context": "https://www.w3.org/ns/activitystreams",
        "id": settings.url(f"activities/{uuid.uuid4()}"),
        "type": kind,
        "actor": signer_actor,
        "object": follow,
    }
    if worker is not None:
        await worker.enqueue(
            Task(response["id"], inbox, f"{signer_actor}#main-key", private_pem, response)
        )
        return
    async with httpx.AsyncClient(timeout=10.0) as client:
        await post_signed(
            client,
            inbox=inbox,
            key_id=f"{signer_actor}#main-key",
            private_pem=private_pem,
            body=json.dumps(response).encode(),
        )
