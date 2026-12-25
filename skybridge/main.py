"""FastAPI application: ActivityPub endpoints + stats/archive UI.

The lifespan starts the in-process delivery worker (and, when
``SKYBRIDGE_INGEST=1``, the live Jetstream consumer). All hostnames come from
:mod:`skybridge.config`, so the same app serves any configured ``SKYBRIDGE_DOMAIN``.

Database access is blocking, and one event loop runs every request, the
Jetstream consumer and delivery. So a route that reads the database is a plain
``def``, which FastAPI runs on its thread pool; a route that must stay
``async`` (it awaits other work, or creates a task) hands its database calls
to :func:`run_in_threadpool`. An ``async def`` route that queries inline holds
up everything else for as long as the query runs.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import secrets
import threading
from collections.abc import Sequence
from contextlib import asynccontextmanager, suppress
from datetime import UTC, datetime
from pathlib import Path
from time import monotonic
from typing import Any

from fastapi import FastAPI, Form, Request, Response
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from sqlalchemy import Row, func, literal, literal_column, or_, select, tuple_
from sqlalchemy.orm import Session
from starlette.concurrency import run_in_threadpool

from skybridge import admin, neodb_servers, optout, pipeline, sessions, telemetry
from skybridge.activitypub import inbox as ap_inbox
from skybridge.activitypub import nodeinfo, objects, webfinger
from skybridge.activitypub.actors import RELAY_DID, get_relay_keys, person_actor, relay_actor
from skybridge.activitypub.delivery import DeliveryWorker
from skybridge.activitypub.inbox import handle_inbox
from skybridge.activitypub.relays import reconcile_relays
from skybridge.atproto import archive as archive_replay
from skybridge.atproto import backfill, discover, identity, jetstream, oauth
from skybridge.config import get_settings
from skybridge.db import indexed_by, init_db, session_scope
from skybridge.models import BridgedActor, Cursor, Record, Work
from skybridge.stats import cached_stats, stats_refresh_loop, usage_refresh_loop
from skybridge.translate import works

log = logging.getLogger("skybridge")

AP_CONTENT_TYPE = "application/activity+json"
_TEMPLATES = Jinja2Templates(directory=str(Path(__file__).parent / "web"))


@asynccontextmanager
async def lifespan(app: FastAPI):
    logging.basicConfig(level=os.environ.get("SKYBRIDGE_LOG", "INFO"))
    telemetry.init_sentry()  # first, so failures below are captured when enabled
    # Before any task below starts: this is the one place planner statistics
    # are refreshed, and ANALYZE holds the write lock (see db._refresh_stats).
    init_db(refresh_stats=True)
    get_relay_keys()  # operator-provided; fail fast if missing
    worker = DeliveryWorker()
    worker.start()
    app.state.worker = worker

    relay_task = asyncio.create_task(reconcile_relays(worker), name="relay-reconcile")
    app.state.relay_task = relay_task

    servers_task = asyncio.create_task(neodb_servers.refresh_loop(), name="neodb-servers")
    app.state.servers_task = servers_task

    ingest_task: asyncio.Task | None = None
    if os.environ.get("SKYBRIDGE_INGEST") == "1":
        from skybridge.atproto.jetstream import run as jetstream_run

        ingest_task = asyncio.create_task(jetstream_run(worker), name="ingest")
    app.state.ingest_task = ingest_task

    # Runs archive imports requested from the admin view or the CLI, and
    # resumes one left unfinished by a restart.
    archive_task = asyncio.create_task(
        archive_replay.watch_jobs(worker=worker), name="archive-jobs"
    )
    app.state.archive_task = archive_task

    # Keeps the resolved admin set warm off-thread, so is_admin() never has to
    # do a blocking identity resolution inside a request.
    admin_task = asyncio.create_task(admin.refresh_loop(), name="admin-refresh")
    app.state.admin_task = admin_task

    # Counts the NodeInfo document serves. Off in its own slow loop because
    # they are whole-table aggregates and nothing waits on them being current.
    usage_task = asyncio.create_task(usage_refresh_loop(), name="usage-refresh")
    app.state.usage_task = usage_task

    # The dashboard and /stats figures, likewise: recounted every few minutes
    # off-thread, so serving them never runs a query.
    stats_task = asyncio.create_task(stats_refresh_loop(), name="stats-refresh")
    app.state.stats_task = stats_task

    try:
        async with ap_inbox.shared_client():
            yield
    finally:
        if ingest_task is not None:
            ingest_task.cancel()
        archive_task.cancel()
        with suppress(asyncio.CancelledError):
            await archive_task
        admin_task.cancel()
        with suppress(asyncio.CancelledError):
            await admin_task
        usage_task.cancel()
        with suppress(asyncio.CancelledError):
            await usage_task
        stats_task.cancel()
        with suppress(asyncio.CancelledError):
            await stats_task
        if not relay_task.done():
            relay_task.cancel()
            with suppress(asyncio.CancelledError):
                await relay_task
        servers_task.cancel()
        with suppress(asyncio.CancelledError):
            await servers_task
        # Imports must stop enqueueing before worker.stop() awaits the queue
        # drain, or a long replay stalls shutdown / feeds a dead queue.
        await backfill.cancel_all_imports()
        await archive_replay.cancel()
        await worker.stop()


app = FastAPI(title="Skybridge", lifespan=lifespan)
app.mount("/static", StaticFiles(directory=Path(__file__).parent / "static"), name="static")


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
def _wants_ap(request: Request) -> bool:
    accept = request.headers.get("accept", "")
    return "activity+json" in accept or "ld+json" in accept or "application/json" in accept


def ap_response(doc: dict[str, Any], status: int = 200) -> Response:
    return JSONResponse(doc, status_code=status, media_type=AP_CONTENT_TYPE)


def _handle_of(did: str) -> str:
    with session_scope() as session:
        row = session.get(BridgedActor, did)
        return row.handle if row else did


def _actor_for_ident(session: Session, ident: str) -> BridgedActor | None:
    """Resolve a ``/users/<ident>`` path segment to a bridged (non-relay) actor.

    Accepts the live handle, the DID, or a handle the author has since renamed
    away from — every URL we ever published stays dereferenceable.
    """
    did = identity.did_for_ident(session, ident)
    if did is None or did == RELAY_DID:
        return None
    return session.get(BridgedActor, did)


def _stored_object_id(ap_object_json: str | None) -> str | None:
    """The id of a stored ``Note``, or ``None`` when it can't be read."""
    try:
        obj = json.loads(ap_object_json or "")
    except ValueError:
        return None
    return obj.get("id") if isinstance(obj, dict) else None


# --------------------------------------------------------------------------- #
# Discovery
# --------------------------------------------------------------------------- #
@app.get("/.well-known/webfinger")
def well_known_webfinger(resource: str = "") -> Response:
    jrd = webfinger.resolve(resource)
    if jrd is None:
        return JSONResponse({"error": "not found"}, status_code=404)
    return JSONResponse(jrd, media_type="application/jrd+json")


@app.get("/.well-known/nodeinfo")
async def well_known_nodeinfo() -> Response:
    return JSONResponse(nodeinfo.discovery())


@app.get("/nodeinfo/2.1")
async def nodeinfo_document() -> Response:
    return JSONResponse(nodeinfo.document())


@app.get("/robots.txt")
async def robots_txt() -> Response:
    return PlainTextResponse("User-agent: *\nAllow: /\n")


# --------------------------------------------------------------------------- #
# Actors + inboxes
# --------------------------------------------------------------------------- #
@app.get("/actor")
async def get_relay_actor() -> Response:
    return ap_response(relay_actor())


async def _inbox(request: Request, target_actor_id: str) -> Response:
    """Shared inbox handling: parse the body, authenticate what we act on,
    then dispatch to :func:`handle_inbox`."""
    body = await request.body()
    try:
        activity = json.loads(body)
    except ValueError:
        return JSONResponse({"error": "invalid json"}, status_code=400)
    if not isinstance(activity, dict):
        return JSONResponse({"error": "activity must be an object"}, status_code=400)
    if ap_inbox.needs_authentication(activity):
        path = request.url.path
        if request.url.query:
            path += "?" + request.url.query
        ok = await ap_inbox.authenticate(
            activity,
            method=request.method,
            path=path,
            headers=dict(request.headers),
            body=body,
        )
        if not ok:
            return JSONResponse({"error": "signature required"}, status_code=401)
    status = await handle_inbox(
        activity,
        target_actor_id=target_actor_id,
        worker=getattr(app.state, "worker", None),
    )
    return Response(status_code=status)


@app.post("/actor/inbox")
@app.post("/inbox")
async def relay_inbox(request: Request) -> Response:
    return await _inbox(request, get_settings().relay_actor_id)


# The partial indexes over the published Notes (see models.Record), one for
# each way the public pages list them.
AUTHOR_POSTS = "ix_record_author_posts"
WORK_POSTS = "ix_record_work_posts"

# Insertion order. `record` is a rowid table that never deletes a row, so its
# rowid only grows; the primary key index on at_uri is a separate one. Every
# index also ends on the rowid, so it breaks ties in an index's own order.
_record_rowid = literal_column("record.rowid")


def _published(stmt: Any, index: str, *where: Any) -> Any:
    """``stmt`` limited to the records that hold a live, published Note,
    and read through ``index``, one of the partial indexes over exactly them.

    The two terms below are those indexes' predicate: SQLite can use one
    only when the query repeats it. The index is pinned rather than left to
    the planner; see :func:`skybridge.db.indexed_by` for why.
    """
    return stmt.with_hint(Record, indexed_by(index), "sqlite").where(
        Record.ap_object_json.isnot(None), Record.deleted_at.is_(None), *where
    )


def _post_count(session: Session, did: str) -> int:
    """How many live Notes ``did`` has: a count over the partial index alone."""
    count = select(func.count()).select_from(Record)
    return session.scalar(_published(count, AUTHOR_POSTS, Record.did == did)) or 0


@app.get("/users/{ident}")
def get_user(ident: str, request: Request) -> Response:
    wants_ap = _wants_ap(request)
    with session_scope() as session:
        actor = _actor_for_ident(session, ident)
        if actor is None:
            return JSONResponse({"error": "not found"}, status_code=404)
        # An opted-out actor is Gone: don't serve its profile.
        if actor.opted_out:
            return JSONResponse({"error": "gone"}, status_code=410)
        # Reached under a retired handle: send callers to the canonical URL
        # rather than serving one actor under two ids.
        if ident != actor.handle:
            return RedirectResponse(get_settings().actor_id(actor.handle), status_code=301)
        doc = person_actor(actor)
        if wants_ap:
            # Peers fetch this on every delivery they verify; the post count
            # is only for the HTML page.
            return ap_response(doc)
        profile: dict[str, Any] = {
            "name": actor.display_name or actor.handle,
            "handle": actor.handle,
            "did": actor.did,
            "avatar": actor.avatar,
            "post_count": _post_count(session, actor.did),
            "no_unauthenticated": bool(actor.no_unauthenticated),
        }
    # An author hiding from signed-out readers gets the identity-only page:
    # don't list their posts on it (see _hides_from_anonymous).
    posts = (
        []
        if profile["no_unauthenticated"]
        else _record_rows(_recent_posts(AUTHOR_POSTS, Record.did == profile["did"]))
    )
    return _TEMPLATES.TemplateResponse(
        request,
        "profile.html",
        {**profile, "posts": posts, "actor_id": doc["id"], "settings": get_settings()},
    )


def _canonical_actor_id(ident: str) -> str:
    """The actor id for ``ident``, under the live handle when it is a retired one."""
    with session_scope() as session:
        actor = _actor_for_ident(session, ident)
        target = actor.handle if actor is not None else ident
    return get_settings().actor_id(target)


@app.post("/users/{ident}/inbox")
async def user_inbox(ident: str, request: Request) -> Response:
    # A POST can't be redirected safely, so a delivery addressed to a retired
    # handle is accepted here and attributed to the canonical actor.
    return await _inbox(request, await run_in_threadpool(_canonical_actor_id, ident))


@app.get("/users/{ident}/followers")
def user_followers(ident: str) -> Response:
    actor_id = _canonical_actor_id(ident)
    return ap_response(
        {
            "@context": "https://www.w3.org/ns/activitystreams",
            "id": f"{actor_id}/followers",
            "type": "OrderedCollection",
            "totalItems": 0,
            "orderedItems": [],
        }
    )


# Note ids per outbox page. An author can hold hundreds of thousands of Notes,
# and each id is read out of its stored Note, so the outbox is paged.
OUTBOX_ITEMS = 100

_AS_CONTEXT = "https://www.w3.org/ns/activitystreams"


def _outbox_page(
    session: Session, actor: BridgedActor, outbox: str, max_id: int | None
) -> dict[str, Any]:
    """One ``OrderedCollectionPage`` of the author's Notes, newest first.

    Keyed on the last item's rowid (``max_id``), so a page is one walk of
    ix_record_author_posts from where the last one stopped, however deep.
    The rowid breaks ties between equal ``created_at`` values, in the
    index's own order.
    """
    settings = get_settings()
    query = _published(
        select(Record.rkey, Record.ap_object_json, _record_rowid),
        AUTHOR_POSTS,
        Record.did == actor.did,
    )
    rows: Sequence[Row[Any]] = []
    after = None
    if max_id is not None:
        after = session.scalar(select(Record.created_at).where(_record_rowid == max_id))
        if after is not None:
            cursor = tuple_(literal(after, Record.created_at.type), literal(max_id))
            query = query.where(tuple_(Record.created_at, _record_rowid) < cursor)
    # A cursor that names no record has nothing after it.
    if max_id is None or after is not None:
        rows = session.execute(
            query.order_by(Record.created_at.desc(), _record_rowid.desc()).limit(OUTBOX_ITEMS + 1)
        ).all()
    page_id = f"{outbox}?page=true" + (f"&max_id={max_id}" if max_id is not None else "")
    doc: dict[str, Any] = {
        "id": page_id,
        "type": "OrderedCollectionPage",
        "partOf": outbox,
        # Prefer each Note's own id: posts minted before a rename keep the
        # handle they were published under.
        "orderedItems": [
            _stored_object_id(ap_object_json) or settings.post_id(actor.handle, rkey)
            for rkey, ap_object_json, _rowid in rows[:OUTBOX_ITEMS]
        ],
    }
    if len(rows) > OUTBOX_ITEMS:
        doc["next"] = f"{outbox}?page=true&max_id={rows[OUTBOX_ITEMS - 1][2]}"
    return doc


@app.get("/users/{ident}/outbox")
def user_outbox(ident: str, page: bool = False, max_id: int | None = None) -> Response:
    settings = get_settings()
    with session_scope() as session:
        actor = _actor_for_ident(session, ident)
        actor_id = settings.actor_id(actor.handle if actor is not None else ident)
        outbox = f"{actor_id}/outbox"
        if actor is None:
            return ap_response(
                {
                    "@context": _AS_CONTEXT,
                    "id": outbox,
                    "type": "OrderedCollection",
                    "totalItems": 0,
                    "orderedItems": [],
                }
            )
        if page or max_id is not None:
            return ap_response(
                {"@context": _AS_CONTEXT, **_outbox_page(session, actor, outbox, max_id)}
            )
        # The collection carries its first page inline, so a reader that only
        # wants the newest Notes needs one request; `next` leads to the rest.
        return ap_response(
            {
                "@context": _AS_CONTEXT,
                "id": outbox,
                "type": "OrderedCollection",
                "totalItems": _post_count(session, actor.did),
                "first": _outbox_page(session, actor, outbox, None),
            }
        )


# Records stored before render_facets validated link schemes may carry unsafe
# hrefs (e.g. javascript:). Every href the translator emits today is validated
# at render time (render_facets, translate.richtext), so this only cleans up
# already-stored content; it matches by regex because that generated HTML
# always double-quotes its attributes.
#
# It has to match inside an anchor tag rather than anywhere in the fragment: a
# review body that *mentions* href="..." in its prose keeps those quotes as a
# text node (the sanitizer escapes < > and & there, not quotes), and stripping
# that would eat the author's words. Anchoring on <a and forbidding > in
# between cannot reach a text node, since text nodes carry no unescaped >.
# The scheme test is case-insensitive to agree with the sanitizer, which
# accepts HTTPS:// and leaves the case as the author wrote it.
_UNSAFE_HREF = re.compile(r'(<a\b[^>]*?\s)href="(?!https?://)[^"]*"', re.IGNORECASE)


def _plain_text(fragment: str) -> str:
    """Collapse a generated HTML fragment to a single line of plain text."""
    return " ".join(re.sub(r"<[^>]+>", " ", fragment).split())


def _display_time(iso: str) -> str:
    """An ISO-8601 timestamp as ``YYYY-MM-DD HH:MM UTC``.

    Falls back to the raw leading date: ``published`` comes from the author's
    own record, so it is not guaranteed to parse.
    """
    try:
        stamp = datetime.fromisoformat(iso)
    except ValueError:
        return iso[:10]
    if stamp.tzinfo is None:
        stamp = stamp.replace(tzinfo=UTC)
    return stamp.astimezone(UTC).strftime("%Y-%m-%d %H:%M UTC")


def _short_age(stamp: datetime) -> str:
    """How long ago ``stamp`` was, as a compact ``12s``/``4m``/``3h``/``2d``."""
    seconds = max(0, int((datetime.now(UTC) - stamp).total_seconds()))
    for limit, unit, size in ((60, "s", 1), (3600, "m", 60), (86400, "h", 3600)):
        if seconds < limit:
            return f"{seconds // size}{unit}"
    return f"{seconds // 86400}d"


def _facets(obj: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """The Note's NeoDB ``relatedWith`` facets, keyed by type (first wins)."""
    out: dict[str, dict[str, Any]] = {}
    for facet in obj.get("relatedWith") or []:
        if isinstance(facet, dict) and isinstance(facet.get("type"), str):
            out.setdefault(facet["type"], facet)
    return out


def _rating_value(facet: dict[str, Any] | None) -> float | None:
    """The numeric score of a ``Rating`` facet, if it holds one.

    Stored Notes are re-read years after they were written, so the shape is
    checked rather than trusted (a bool is an int in Python, and is not a score).
    """
    value = facet.get("value") if facet else None
    if isinstance(value, int | float) and not isinstance(value, bool):
        return value
    return None


def _review_doc(note: dict[str, Any], handle: str) -> dict[str, Any] | None:
    """A schema.org ``Review`` for a bridged Note, or ``None`` when the Note
    states neither a rating nor review text.

    The same facts the ``Note`` carries in NeoDB's vocabulary, restated in the
    one search engines and unfurlers read. ``itemReviewed`` is left to the
    caller: a post page names the work, an item page nests the review inside it.
    """
    facets = _facets(note)
    rating, comment = facets.get("Rating"), facets.get("Comment")
    if rating is None and comment is None:
        return None
    published = note.get("published") or ""
    doc: dict[str, Any] = {
        "@type": "Review",
        "url": note.get("id"),
        "datePublished": published,
        "dateModified": note.get("updated") or published,
        "author": {"@type": "Person", "name": handle, "url": get_settings().actor_id(handle)},
    }
    value = _rating_value(rating)
    if rating is not None and value is not None:
        doc["reviewRating"] = {
            "@type": "Rating",
            "ratingValue": value,
            # Every facet the translator writes carries both bounds; the
            # defaults only cover a Note stored malformed.
            "bestRating": rating.get("best", 10),
            "worstRating": rating.get("worst", 1),
        }
    # Spoiler-marked text stays behind the page's disclosure control, so it is
    # not restated in the machine-readable copy.
    if comment is not None and not note.get("sensitive"):
        body = _plain_text(str(comment.get("content") or ""))
        if body:
            doc["reviewBody"] = body
    return doc


def _review_schema(obj: dict[str, Any], ctx: dict[str, Any]) -> dict[str, Any] | None:
    """The post page's standalone ``Review``: :func:`_review_doc`, plus the work
    it is about and its own JSON-LD context."""
    doc = _review_doc(obj, ctx["handle"])
    if doc is None:
        return None
    work = ctx["work"]
    if work is not None and work.get("name"):
        item: dict[str, Any] = {
            "@type": works.schema_type_for_ap_type(work.get("type")),
            "name": work["name"],
        }
        if work.get("href"):
            item["url"] = work["href"]
        if work.get("image"):
            item["image"] = work["image"]
        doc["itemReviewed"] = item
    return {"@context": "https://schema.org", **doc}


# How long a work's rating average is reused. Every Note delivered to a
# Mastodon server makes it fetch the catalog page the Note links to, for a
# preview card, so one Note brings a burst of requests for the same work.
RATING_TTL = 600.0
_RATING_CACHE_MAX = 4096
# work_key -> (the work's Notes when counted, when, the average)
_rating_cache: dict[str, tuple[tuple[Any, ...], float, dict[str, Any] | None]] = {}
_rating_lock = threading.Lock()
# The burst arrives all at once, so concurrent misses for one work must wait
# for a single count rather than each run their own. Striped, so the locks
# stay a fixed set however many works are requested.
_rating_count_locks = tuple(threading.Lock() for _ in range(64))


def reset_caches() -> None:
    """Forget the per-work rating averages (tests, and a swapped database)."""
    with _rating_lock:
        _rating_cache.clear()


def _rating_token(work_key: str) -> tuple[Any, ...]:
    """How many Notes the work has, and the newest one's creation time.

    Read from ix_record_work_posts alone. A retraction takes its Note out of
    that index and a new Note adds one, so either changes this, and the
    cached average is recounted at once rather than after the TTL: an
    opted-out author's score must not stay on the page.
    """
    query = select(func.count(), func.max(Record.created_at)).select_from(Record)
    with session_scope() as session:
        return tuple(
            session.execute(_published(query, WORK_POSTS, Record.work_key == work_key)).one()
        )


def _cached_rating(work_key: str, token: tuple[Any, ...]) -> tuple[bool, dict[str, Any] | None]:
    with _rating_lock:
        hit = _rating_cache.get(work_key)
    if hit is not None and hit[0] == token and monotonic() - hit[1] < RATING_TTL:
        return True, hit[2]
    return False, None


def _aggregate_rating(work_key: str) -> dict[str, Any] | None:
    """The mean of every rating bridged for a work, or ``None`` if it has none.

    Reused while the work's Notes stay the same (see :func:`_rating_token`),
    for at most :data:`RATING_TTL` seconds, which bounds how long an edited
    rating takes to show. Computing it parses every published Note of the
    work, and a popular album has a Note for every listening session of
    every listener.
    """
    token = _rating_token(work_key)
    found, aggregate = _cached_rating(work_key, token)
    if found:
        return aggregate
    with _rating_count_locks[hash(work_key) % len(_rating_count_locks)]:
        # Another request may have counted it while this one waited.
        found, aggregate = _cached_rating(work_key, token)
        if found:
            return aggregate
        aggregate = _count_rating(work_key)
        with _rating_lock:
            if len(_rating_cache) >= _RATING_CACHE_MAX:
                # Crude, and enough: the cache only absorbs bursts, so
                # starting over costs one recount per work.
                _rating_cache.clear()
            _rating_cache[work_key] = (token, monotonic(), aggregate)
    return aggregate


def _count_rating(work_key: str) -> dict[str, Any] | None:
    """:func:`_aggregate_rating`, uncached.

    Deliberately unfiltered and uncapped, unlike the listing beside it: an
    average is a statistic over all the ratings, and it attributes no score to
    anyone, so an author hiding their posts from signed-out readers is still
    counted here. Only a retracted record drops out — an opt-out tombstones the
    data rather than hiding it.
    """
    with session_scope() as session:
        notes = session.scalars(
            _published(select(Record.ap_object_json), WORK_POSTS, Record.work_key == work_key)
        )
        facets = [_facets(json.loads(note)).get("Rating") for note in notes if note]
    scored = [(facet, _rating_value(facet)) for facet in facets if facet is not None]
    scores = [value for _facet, value in scored if value is not None]
    if not scores:
        return None
    mean = round(sum(scores) / len(scores), 1)
    first = scored[0][0]
    return {
        "@type": "AggregateRating",
        # A whole number stays whole: "8" reads better than "8.0", and nothing
        # downstream distinguishes them.
        "ratingValue": int(mean) if mean == int(mean) else mean,
        "ratingCount": len(scores),
        "bestRating": first.get("best", 10),
        "worstRating": first.get("worst", 1),
    }


def _work_schema(
    doc: dict[str, Any],
    records: list[Record],
    handles: dict[str, str],
    aggregate: dict[str, Any] | None,
) -> dict[str, Any]:
    """schema.org description of a catalog item and the marks bridged for it.

    The AP catalog object at the same URL says this in NeoDB's vocabulary, which
    only NeoDB peers read. The nested reviews are the posts the page itself
    lists; ``aggregate`` counts every rating (see :func:`_aggregate_rating`) and
    is shown on the page in its own right.
    """
    item: dict[str, Any] = {
        "@context": "https://schema.org",
        "@type": works.schema_type_for_ap_type(doc.get("type")),
        "@id": doc["id"],
        "url": doc["id"],
        "name": doc["name"],
    }
    if doc.get("cover_image_url"):
        item["image"] = doc["cover_image_url"]
    # The identifier URLs that let a NeoDB peer merge this work also tell a
    # search engine which known thing it is.
    same_as = [e["url"] for e in doc.get("external_resources") or [] if e.get("url")]
    if same_as:
        item["sameAs"] = same_as
    if doc.get("isbn"):
        item["isbn"] = doc["isbn"]
    if aggregate is not None:
        item["aggregateRating"] = aggregate

    reviews = []
    for record in records:
        note = json.loads(record.ap_object_json or "{}")
        review = _review_doc(note, handles.get(record.did, record.did))
        if review is not None:
            reviews.append(review)
    if reviews:
        item["review"] = reviews
    return item


def _post_page_ctx(obj: dict[str, Any], ident: str, at_uri: str) -> dict[str, Any]:
    """Template context for the human-readable view of a Note."""
    handle = _handle_of(ident) if ident.startswith("did:") else ident
    work: dict[str, Any] | None = None
    hashtags: list[str] = []
    for tag in obj.get("tag") or []:
        if tag.get("type") == "Hashtag":
            hashtags.append(tag.get("name", ""))
        elif tag.get("href") and work is None:
            work = {
                "name": tag.get("name"),
                "href": tag["href"],
                "image": tag.get("image"),
                "type": tag.get("type"),
            }
    # Keeps the opening <a (group 1), drops only its href.
    content = _UNSAFE_HREF.sub(r"\1", obj.get("content", ""))
    if obj.get("sensitive"):
        description = obj.get("summary") or "Sensitive content"
    else:
        description = _plain_text(content)[:200]
    published = obj.get("published") or ""
    updated = obj.get("updated")
    ctx = {
        "og_title": obj.get("name") or f"Post by @{handle}",
        "title": obj.get("name"),
        "handle": handle,
        "author_url": get_settings().actor_id(handle),
        "content": content,
        "sensitive": bool(obj.get("sensitive")),
        "summary": obj.get("summary"),
        "published": published,
        "updated": updated,
        "published_display": _display_time(published) if published else "",
        "hashtags": hashtags,
        "work": work,
        "url": obj["id"],
        "at_uri": at_uri,
        "description": description,
        "settings": get_settings(),
    }
    ctx["schema"] = _review_schema(obj, ctx)
    return ctx


def _hides_from_anonymous(ident: str) -> bool:
    """Does this author carry Bluesky's ``!no-unauthenticated`` label?

    These pages have no sign-in, so "hidden from logged-out readers" can only
    mean hidden from everyone here. It gates the HTML views alone — the AP
    representation is unchanged, because a peer that already follows the
    author is exactly the audience the label still allows.
    """
    actor = identity.actor_by_ident(ident)
    return actor is not None and bool(actor.no_unauthenticated)


@app.get("/users/{ident}/posts/{rkey}")
def get_post(ident: str, rkey: str, request: Request) -> Response:
    view = objects.get_post_view(ident, rkey)
    wants_ap = _wants_ap(request)
    if view is None:
        if wants_ap:
            return JSONResponse({"error": "not found"}, status_code=404)
        return HTMLResponse("<h1>404</h1><p>No such post.</p>", status_code=404)
    obj = view.document
    if wants_ap:
        status = 410 if obj.get("type") == "Tombstone" else 200
        return ap_response(obj, status=status)
    if obj.get("type") == "Tombstone":
        return HTMLResponse("<h1>410</h1><p>This post was deleted.</p>", status_code=410)
    ctx = _post_page_ctx(obj, ident, view.at_uri)
    ctx["no_unauthenticated"] = _hides_from_anonymous(ident)
    return _TEMPLATES.TemplateResponse(request, "post.html", ctx)


@app.get("/objects/{ident}/{rkey}")
def get_object(ident: str, rkey: str, request: Request) -> Response:
    return get_post(ident, rkey, request)


@app.get("/catalog/{work_type}/{work_id}")
def get_catalog(work_type: str, work_id: str, request: Request) -> Response:
    doc = objects.get_work_object(work_type, work_id)
    if doc is None:
        return JSONResponse({"error": "not found"}, status_code=404)
    if _wants_ap(request):
        return ap_response(doc)
    identifiers = [(k, doc[key]) for k, key in (("IMDb", "imdb"), ("ISBN", "isbn")) if doc.get(key)]
    work_key = f"{work_type}:{work_id}"
    # This page is public, so authors hiding from signed-out readers stay out
    # of the listing. The rating average counts them all the same: see
    # _aggregate_rating.
    records = _recent_posts(
        WORK_POSTS,
        Record.work_key == work_key,
        Record.did.not_in(_anonymous_hidden_dids()),
    )
    aggregate = _aggregate_rating(work_key)
    return _TEMPLATES.TemplateResponse(
        request,
        "work.html",
        {
            "title": doc["name"],
            "category": doc["category"],
            "poster": doc.get("cover_image_url"),
            "url": doc["id"],
            "links": [e["url"] for e in doc.get("external_resources", [])],
            "identifiers": identifiers,
            "peers": neodb_servers.peer_links(doc["id"]),
            "posts": _record_rows(records),
            # The template reads the JSON-LD object itself, so what the page
            # shows and what it marks up cannot drift apart.
            "rating": aggregate,
            "schema": _work_schema(doc, records, _handles_for(records), aggregate),
            "settings": get_settings(),
        },
    )


@app.get("/~neodb~/{path:path}")
async def neodb_marker_redirect(path: str, request: Request) -> Response:
    # Outgoing Note content links carry the /~neodb~/ marker so NeoDB peers
    # rewrite them to their own instance (see translate/neodb.py); every
    # other reader lands here and gets the plain local page. lstrip guards
    # against a protocol-relative ("//host/...") open redirect; backslashes
    # count too, since browsers normalize "\" to "/" when resolving Location.
    target = "/" + path.lstrip("/\\")
    if request.url.query:
        target += "?" + request.url.query
    return RedirectResponse(target, status_code=302)


# --------------------------------------------------------------------------- #
# Opt-out (AT Protocol user self-service)
# --------------------------------------------------------------------------- #
def _status_ctx(did: str, fallback_handle: str | None = None) -> dict[str, Any]:
    """Template context describing a DID's bridging status."""
    st = optout.lookup_status(did)
    return {
        "did": st.did,
        "handle": st.handle or fallback_handle or st.did,
        "bridged": st.bridged,
        "opted_out": st.opted_out,
        "record_count": st.record_count,
        "recent": _record_rows(st.recent_rows),
        "hide_from_recommendations": st.hide_from_recommendations,
        "no_unauthenticated": st.no_unauthenticated,
    }


def _admin_ctx(estimate: archive_replay.PlanEstimate | None = None) -> dict[str, Any]:
    """Operational state for the admin panel (DB-only; no network calls)."""
    settings = get_settings()
    with session_scope() as db:
        cursor = db.get(Cursor, 1)
        cursor_seq = cursor.seq if cursor is not None else None
    # Ingest liveness: a stalled loop leaves this standing still while every
    # page on the site still answers, which is exactly what the container
    # healthcheck cannot see.
    last_event = jetstream.last_event_at()
    job = archive_replay.current_job()
    return {
        "cursor_seq": cursor_seq,
        "last_event_at": last_event,
        "last_event_ago": _short_age(last_event) if last_event else None,
        "is_v2": settings.jetstream_is_v2,
        "has_api_key": bool(settings.jetstream_api_key),
        "can_import": settings.jetstream_is_v2 and bool(settings.jetstream_api_key),
        "running": archive_replay.is_running(),
        "job": job,
        # A failed import keeps its progress, so handing it back to the
        # watcher costs nothing already downloaded. See archive.resume_failed.
        "resumable": job is not None and job.state == "failed",
        "collections": discover.report(),
        "wanted": set(settings.wanted_collections),
        "estimate": estimate,
    }


def _optout_page(
    request: Request,
    *,
    session: sessions.Session | None = None,
    message: str | None = None,
    q: str = "",
    status_code: int = 200,
    estimate: archive_replay.PlanEstimate | None = None,
) -> Response:
    """Render the self-service page: sign-in form, or the account view."""
    is_admin = session is not None and admin.is_admin(session.did)
    return _TEMPLATES.TemplateResponse(
        request,
        "manage.html",
        {
            "message": message,
            "q": q,
            "signed_in": session is not None,
            "status": _status_ctx(session.did, session.handle) if session else None,
            "csrf": session.csrf if session else None,
            "settings": get_settings(),
            "is_admin": is_admin,
            "admin": _admin_ctx(estimate) if is_admin else None,
        },
        status_code=status_code,
    )


def _current_session(request: Request) -> sessions.Session | None:
    return sessions.get(request.cookies.get(sessions.COOKIE_NAME))


@app.get("/manage", response_class=HTMLResponse)
def optout_form(request: Request) -> Response:
    # Status is only shown to the signed-in account holder: an open lookup
    # would let anyone enumerate what we hold about a user.
    return _optout_page(request, session=_current_session(request))


def _optout_error(
    request: Request, wants_html: bool, msg: str, code: str, status: int, q: str = ""
) -> Response:
    if wants_html:
        return _optout_page(request, message=msg, q=q, status_code=status)
    return JSONResponse({"ok": False, "error": code}, status_code=status)


@app.post("/manage")
async def optout_submit(request: Request, identifier: str = Form(...)) -> Response:
    """Start the atproto OAuth sign-in that gates the self-service actions.

    The user proves control of the account by logging in on their OWN
    authorization server (no passwords ever touch this relay); the callback
    opens a short-lived session and the account view offers the actions.
    """
    wants_html = "text/html" in request.headers.get("accept", "")
    flow = await asyncio.to_thread(oauth.start_flow, identifier)
    if flow is None:
        return _optout_error(
            request,
            wants_html,
            "Could not start sign-in for that account — check the handle or DID.",
            "oauth_start_failed",
            400,
            q=identifier,
        )
    if wants_html:
        return RedirectResponse(flow.authorize_url, status_code=303)
    return JSONResponse({"ok": True, "authorize_url": flow.authorize_url, "state": flow.state})


def _action_session(request: Request, csrf: str) -> sessions.Session | None:
    """The caller's session, iff the form echoed its CSRF token."""
    session = _current_session(request)
    if session is None or not csrf or not secrets.compare_digest(csrf, session.csrf):
        return None
    return session


_SESSION_EXPIRED = "Your sign-in has expired — please sign in again."


@app.post("/manage/opt-out", response_class=HTMLResponse)
async def optout_action_opt_out(request: Request, csrf: str = Form("")) -> Response:
    session = _action_session(request, csrf)
    if session is None:
        return _optout_error(request, True, _SESSION_EXPIRED, "session_expired", 401)
    purged = await optout.opt_out(session.did, worker=getattr(app.state, "worker", None))
    msg = f"{session.handle} opted out; {purged} bridged record(s) deleted."
    return await run_in_threadpool(_optout_page, request, session=session, message=msg)


@app.post("/manage/opt-in", response_class=HTMLResponse)
def optout_action_opt_in(request: Request, csrf: str = Form("")) -> Response:
    session = _action_session(request, csrf)
    if session is None:
        return _optout_error(request, True, _SESSION_EXPIRED, "session_expired", 401)
    was_out = optout.opt_in(session.did)
    msg = (
        f"{session.handle} is opted back in; future activity will bridge again."
        if was_out
        else f"{session.handle} was not opted out."
    )
    return _optout_page(request, session=session, message=msg)


@app.post("/manage/import", response_class=HTMLResponse)
async def optout_action_import(request: Request, csrf: str = Form("")) -> Response:
    """Kick off a background import of the account's recent activity."""
    session = _action_session(request, csrf)
    if session is None:
        return _optout_error(request, True, _SESSION_EXPIRED, "session_expired", 401)
    # Async because the import is a task on this loop; the opt-out check
    # beside it is a query, so it goes to a thread first.
    if await run_in_threadpool(optout.is_opted_out, session.did):
        # Server-side guard behind the disabled button: never re-publish an
        # opted-out account's records.
        msg = f"{session.handle} is opted out; import is disabled."
    elif backfill.launch_import(session.did, worker=getattr(app.state, "worker", None)):
        msg = f"Importing recent activity for {session.handle} in the background."
    else:
        msg = f"An import for {session.handle} is already in progress."
    return await run_in_threadpool(_optout_page, request, session=session, message=msg)


def _admin_session(request: Request, csrf: str) -> sessions.Session | None:
    """The caller's session, iff it passed CSRF *and* is an operator.

    Authorisation is on the OAuth-verified DID; see :mod:`skybridge.admin` for
    why the session's handle must not be used for this.
    """
    session = _action_session(request, csrf)
    if session is None or not admin.is_admin(session.did):
        return None
    return session


_NOT_ADMIN = "That account is not an operator of this relay."


@app.post("/manage/admin/import/dry-run", response_class=HTMLResponse)
async def admin_import_dry_run(
    request: Request, csrf: str = Form(""), after_seq: int = Form(0)
) -> Response:
    """Plan the import without downloading, so its byte cost is known first."""
    session = _admin_session(request, csrf)
    if session is None:
        return _optout_error(request, True, _NOT_ADMIN, "forbidden", 403)
    try:
        estimate = await archive_replay.estimate(after_seq=after_seq)
    except archive_replay.ArchiveError as exc:
        return await run_in_threadpool(_optout_page, request, session=session, message=str(exc))
    msg = (
        f"Planned {estimate.segments} segment(s) covering seq "
        f"{estimate.after_seq} to {estimate.before_seq}."
    )
    return await run_in_threadpool(
        _optout_page, request, session=session, message=msg, estimate=estimate
    )


@app.post("/manage/admin/import", response_class=HTMLResponse)
async def admin_import_start(
    request: Request, csrf: str = Form(""), after_seq: int = Form(0)
) -> Response:
    """Start the historical import in the background, on this process."""
    session = _admin_session(request, csrf)
    if session is None:
        return _optout_error(request, True, _NOT_ADMIN, "forbidden", 403)
    settings = get_settings()
    if not settings.jetstream_is_v2 or not settings.jetstream_api_key:
        msg = "Archive import needs a Jetstream v2 endpoint and SKYBRIDGE_JETSTREAM_API_KEY."
    else:
        # Held across the await below: without it two submissions could both
        # find nothing running while the first one writes its job row, and
        # the archive is metered by the byte.
        async with _ADMIN_IMPORT_LOCK:
            msg = await _start_archive_import(after_seq)
    return await run_in_threadpool(_optout_page, request, session=session, message=msg)


_ADMIN_IMPORT_LOCK = asyncio.Lock()


async def _start_archive_import(after_seq: int) -> str:
    if archive_replay.is_running():
        return "An archive import is already running."
    # Async because the import is a task on this loop; the job row is written
    # from a thread first.
    job_id = await run_in_threadpool(archive_replay.create_job, after_seq=after_seq)
    if archive_replay.start(job_id, worker=getattr(app.state, "worker", None)):
        return f"Archive import #{job_id} started in the background."
    # The watcher started a resumed import meanwhile. Left pending, this job
    # would run after it and could download the same range a second time.
    await run_in_threadpool(archive_replay.discard_job, job_id)
    return "An archive import is already running."


@app.post("/manage/admin/import/resume", response_class=HTMLResponse)
def admin_import_resume(request: Request, csrf: str = Form(""), job_id: int = Form(0)) -> Response:
    """Hand a failed import back to the watcher, which resumes its progress."""
    session = _admin_session(request, csrf)
    if session is None:
        return _optout_error(request, True, _NOT_ADMIN, "forbidden", 403)
    resumed = archive_replay.resume_failed(job_id)
    msg = (
        f"Archive import #{resumed} queued again; it resumes from where it stopped."
        if resumed is not None
        else "No failed archive import to resume."
    )
    return _optout_page(request, session=session, message=msg)


@app.post("/manage/admin/import/cancel", response_class=HTMLResponse)
async def admin_import_cancel(request: Request, csrf: str = Form("")) -> Response:
    session = _admin_session(request, csrf)
    if session is None:
        return _optout_error(request, True, _NOT_ADMIN, "forbidden", 403)
    cancelled = await archive_replay.cancel()
    msg = "Archive import cancelled." if cancelled else "No archive import is running."
    return await run_in_threadpool(_optout_page, request, session=session, message=msg)


def _session_cookie_attrs() -> dict[str, Any]:
    # delete_cookie must repeat the attributes set_cookie used, or browsers
    # may treat it as a different cookie and keep the original.
    return {
        "path": "/",
        "httponly": True,
        "samesite": "lax",
        "secure": get_settings().scheme == "https",
    }


@app.post("/manage/signout")
async def optout_signout(request: Request) -> Response:
    sessions.drop(request.cookies.get(sessions.COOKIE_NAME))
    resp = RedirectResponse("/manage", status_code=303)
    resp.delete_cookie(sessions.COOKIE_NAME, **_session_cookie_attrs())
    return resp


@app.get("/oauth/client-metadata.json")
async def oauth_client_metadata() -> Response:
    return JSONResponse(oauth.client_metadata())


@app.get("/oauth/callback", response_class=HTMLResponse)
async def oauth_callback(
    request: Request,
    state: str = "",
    code: str = "",
    iss: str = "",
    error: str = "",
    error_description: str = "",
) -> Response:
    """Finish the OAuth sign-in and open the self-service session."""
    if error:
        msg = error_description or f"Sign-in was not completed ({error})."
        return _optout_error(request, True, msg, error, 400)
    result = await asyncio.to_thread(oauth.finish_flow, state, code, iss or None)
    if result is None:
        return _optout_error(
            request,
            True,
            "Sign-in could not be verified — please try again.",
            "oauth_failed",
            400,
        )
    token = sessions.create(result.did, result.handle)
    # The account holder is here and has just proved control of the DID, so
    # re-read their handle, profile and visibility preferences before showing
    # the status page — otherwise it reports whatever the firehose last
    # happened to tell us. A no-op for a DID we do not bridge or that opted
    # out; peers hear about it only when something actually moved.
    refreshed = await asyncio.to_thread(identity.resync_actor, result.did)
    if refreshed is not None:
        await pipeline.deliver_person_update(
            refreshed, seq=None, worker=getattr(app.state, "worker", None)
        )
    resp = RedirectResponse("/manage", status_code=303)
    resp.set_cookie(
        sessions.COOKIE_NAME,
        token,
        max_age=int(sessions.SESSION_TTL),
        **_session_cookie_attrs(),
    )
    return resp


# --------------------------------------------------------------------------- #
# Stats + archive UI
# --------------------------------------------------------------------------- #
@app.get("/stats")
async def stats_json() -> Response:
    # From memory, kept warm by stats.stats_refresh_loop: some of these counts
    # read millions of rows, and this route is polled by monitors.
    return JSONResponse(cached_stats())


def _work_name(obj: dict[str, Any]) -> str | None:
    """The catalog item a Note marks, from its work tag.

    Marks and reviews are untitled Notes (see translate.neodb), so the work is
    the only human-readable name a listing can show for them.
    """
    for tag in obj.get("tag") or []:
        if isinstance(tag, dict) and tag.get("href") and tag.get("name"):
            return str(tag["name"])
    return None


def _handles_for(rows: list[Record]) -> dict[str, str]:
    """did -> live handle, for the authors of ``rows``."""
    handles: dict[str, str] = {}
    with session_scope() as session:
        for did in {r.did for r in rows}:
            actor = session.get(BridgedActor, did)
            handles[did] = actor.handle if actor else did
    return handles


def _record_rows(rows: list[Record]) -> list[dict[str, Any]]:
    handles = _handles_for(rows)
    out = []
    for r in rows:
        title = None
        post_url = None
        rating = None
        if r.ap_object_json:
            obj = json.loads(r.ap_object_json)
            title = obj.get("name") or _work_name(obj)
            facet = _facets(obj).get("Rating")
            score = _rating_value(facet)
            if facet is not None and score is not None:
                rating = f"{score:g}/{facet.get('best', 10):g}"
            # Link to the id peers hold rather than one rebuilt from the
            # author's current handle: post ids outlive a rename. Archive-only
            # rows have no post page and a deleted one only tombstones, so
            # both keep the archived-record link instead.
            if r.deleted_at is None:
                post_url = obj.get("id")
        out.append(
            {
                "at_uri": r.at_uri,
                "did": r.did,
                "rkey": r.rkey,
                "collection": r.collection,
                "op": r.op,
                "updated_at": r.updated_at,
                "handle": handles.get(r.did, r.did),
                "title": title,
                "post_url": post_url,
                "rating": rating,
            }
        )
    return out


# How many posts the profile and catalog-item pages list.
RECENT_POSTS = 100


def _recent_posts(index: str, *where: Any) -> list[Record]:
    """The most recently bridged live posts matching ``where``, newest first.

    Restricted to records that were actually published to AP and are not
    tombstoned — the ones with a post page to link to. Ordered like
    :func:`user_outbox`, so a profile listing agrees with the AP collection of
    the same posts. ``index`` (:data:`AUTHOR_POSTS` or :data:`WORK_POSTS`)
    holds these rows in this order, so the query stops at the page size.
    """
    with session_scope() as session:
        return list(
            session.scalars(
                _published(select(Record), index, *where)
                .order_by(Record.created_at.desc())
                .limit(RECENT_POSTS)
            )
        )


@app.get("/", response_class=HTMLResponse)
async def dashboard(request: Request) -> Response:
    # Same cache as /stats: this page gets most of the anonymous traffic.
    stats = cached_stats()
    ingest_task = getattr(app.state, "ingest_task", None)
    ingesting = ingest_task is not None and not ingest_task.done()
    return _TEMPLATES.TemplateResponse(
        request,
        "dashboard.html",
        {
            "stats": stats,
            "jetstream_url": get_settings().jetstream_url if ingesting else None,
            "settings": get_settings(),
        },
    )


def _anonymous_hidden_dids() -> Any:
    """Subquery of the DIDs whose records these pages must not show.

    The archive views render the raw source record, so an author carrying
    ``!no-unauthenticated`` has to be filtered out of them as well as out of
    the profile and post pages. The author's own view of their archive is on
    the opt-out page, which is behind an atproto sign-in.
    """
    return select(BridgedActor.did).where(BridgedActor.no_unauthenticated.is_(True))


# How many of the newest records an /archive search reads. A substring match
# over source_json can use no index, so an unbounded search reads the whole
# archive: gigabytes, on a public page.
ARCHIVE_SEARCH_ROWS = 50_000


@app.get("/archive", response_class=HTMLResponse)
def archive(request: Request, q: str = "") -> Response:
    with session_scope() as session:
        # Newest first by insertion, which the table itself is ordered by.
        # Ordering by updated_at instead has no index to read in order, so it
        # sorted every row of the archive on each request.
        stmt = (
            select(Record)
            .where(Record.did.not_in(_anonymous_hidden_dids()))
            .order_by(_record_rowid.desc())
        )
        if q:
            like = f"%{q}%"
            newest = session.scalar(select(func.max(_record_rowid)).select_from(Record)) or 0
            stmt = stmt.where(
                _record_rowid > newest - ARCHIVE_SEARCH_ROWS,
                or_(
                    Record.collection.like(like),
                    Record.rkey.like(like),
                    Record.source_json.like(like),
                ),
            )
        rows = list(session.scalars(stmt.limit(100)))
    return _TEMPLATES.TemplateResponse(
        request,
        "archive.html",
        {
            "rows": _record_rows(rows),
            "total": len(rows),
            "q": q,
            "search_rows": ARCHIVE_SEARCH_ROWS,
            "settings": get_settings(),
        },
    )


def _archive_uri(path: str) -> str:
    """Rebuild the ``at://`` URI addressed by an ``/archive/...`` path.

    Links are minted as ``/archive/{did}/{collection}/{rkey}`` because a proxy
    that normalises request paths (Cloudflare does) decodes the ``%3A`` of an
    encoded ``at://`` URI and then collapses the ``//``, so the handler used to
    look up an ``at:/…`` key that no row has. Links minted before that — and
    the collapsed form they now arrive as — still resolve here.
    """
    path = path.lstrip("/")
    if path.startswith("at:"):
        path = path[3:].lstrip("/")
    return f"at://{path}"


@app.get("/archive/{at_uri:path}", response_class=HTMLResponse)
def archive_detail(request: Request, at_uri: str) -> Response:
    at_uri = _archive_uri(at_uri)
    with session_scope() as session:
        record = session.get(Record, at_uri)
        if record is None:
            return HTMLResponse("<h1>404</h1><p>No such record.</p>", status_code=404)
        author = session.get(BridgedActor, record.did)
        if author is not None and author.no_unauthenticated:
            # Same answer as a record we do not hold: this page shows the raw
            # source record, and there is no signed-in reader to show it to.
            return HTMLResponse("<h1>404</h1><p>No such record.</p>", status_code=404)
        handle = author.handle if author is not None else record.did
        work = None
        if record.work_key:
            w = session.get(Work, record.work_key)
            if w is not None:
                wt, _, wid = w.work_key.partition(":")
                work = {
                    "work_key": w.work_key,
                    "work_type": wt,
                    "work_id": wid,
                    "title": w.title,
                }
        ctx = {
            "record": {
                "at_uri": record.at_uri,
                "rkey": record.rkey,
                "collection": record.collection,
                "op": record.op,
                "handle": handle,
                "updated_at": record.updated_at,
                "deleted_at": record.deleted_at,
            },
            "work": work,
            "source_pretty": json.dumps(json.loads(record.source_json), indent=2),
            "ap_pretty": json.dumps(
                json.loads(record.ap_activity_json) if record.ap_activity_json else {},
                indent=2,
            ),
            "settings": get_settings(),
        }
    return _TEMPLATES.TemplateResponse(request, "record.html", ctx)


@app.get("/catalog", response_class=HTMLResponse)
def catalog(request: Request) -> Response:
    with session_scope() as session:
        # Newest first. first_seen is only ever its insert-time default and no
        # row is deleted, so rowid order is first_seen order, and the table
        # can be read backwards instead of sorting every work.
        rows = list(
            session.scalars(select(Work).order_by(literal_column("work.rowid").desc()).limit(200))
        )
        works = []
        for w in rows:
            wt, _, wid = w.work_key.partition(":")
            works.append(
                {
                    "work_key": w.work_key,
                    "work_type": wt,
                    "work_id": wid,
                    "title": w.title,
                    "creative_work_type": w.creative_work_type,
                    "identifiers_json": w.identifiers_json,
                }
            )
    return _TEMPLATES.TemplateResponse(
        request, "catalog.html", {"works": works, "settings": get_settings()}
    )
