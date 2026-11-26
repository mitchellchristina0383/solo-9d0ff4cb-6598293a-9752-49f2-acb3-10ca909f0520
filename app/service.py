"""Application service: opening tickets and assembling views.

Registration protocol
---------------------
A ticket row is created in the internal ``registering`` state *before* its
object rows and fault rules are written. While that state is set the ticket
is invisible to GET/list and cannot be executed by retry. Registration is
performed under a per-ticket re-entrant lock, which also serializes same-id
concurrent submissions:

* identical submissions converge on the same fully registered ticket;
* a submission whose content conflicts with rows already stored for the id
  gets a ``ValueError`` (mapped to HTTP 409).

If a process dies mid-registration, the job row (and any prefix of object /
rule rows committed by the old per-row writes) survives. Resubmitting the
original request with the same id repairs it: missing objects and rules are
inserted first, preserving every existing row's status, UID and attempts and
every fault rule's ``hit_count``; only then is the restore pass started.
"""
from __future__ import annotations

import re
import sqlite3
from typing import Any

from .config import JOB_PENDING, JOB_REGISTERING
from .db import Store
from .kube import new_uid
from .restore import (
    JobValidationError,
    PlannedObject,
    _job_lock,
    plan_objects,
    request_hash,
    try_run_job,
)
from .target import SimulatedTarget

# How long a same-id submit may wait for another in-flight registration.
# A live holder always finishes (or raises) quickly; the timeout only guards
# against wedged threads in tests.
_OPEN_LOCK_TIMEOUT = 30.0

_HEX_HASH_RE = re.compile(r"^[0-9a-f]{64}$")


def job_view(
    store: Store, job_id: str, *, include_registering: bool = False
) -> dict[str, Any] | None:
    job = store.get_job(job_id)
    if job is None:
        return None
    if job.get("status") == JOB_REGISTERING and not include_registering:
        # "Not registered yet" is externally indistinguishable from unknown.
        return None
    objects = store.list_objects(job_id)
    counts: dict[str, int] = {}
    for o in objects:
        counts[o.status] = counts.get(o.status, 0) + 1
    return {
        **job,
        "counts": counts,
        "objects": [o.view() for o in objects],
    }


def job_summaries(store: Store) -> list[dict[str, Any]]:
    out = []
    for j in store.list_jobs():
        if j.get("status") == JOB_REGISTERING:
            continue
        objects = store.list_objects(j["job_id"])
        counts: dict[str, int] = {}
        for o in objects:
            counts[o.status] = counts.get(o.status, 0) + 1
        out.append({**j, "counts": counts})
    return out


def resolve_faults(
    faults: list[dict[str, Any]] | None, planned: list[PlannedObject]
) -> list[dict[str, Any]]:
    """Validate and normalize fault rules against the planned object keys."""
    faults = faults or []
    if not isinstance(faults, list):
        raise JobValidationError(["'faults' must be an array"])
    planned_keys = {p.key for p in planned}
    resolved_faults: list[dict[str, Any]] = []
    for f in faults:
        if not isinstance(f, dict):
            raise JobValidationError(["each fault rule must be an object"])
        key = f.get("object_key") or (
            f"{f['kind']}/{f['name']}" if f.get("kind") and f.get("name") else None
        )
        if not key:
            raise JobValidationError(
                ["each fault needs 'object_key' ('Kind/name') or kind+name"]
            )
        if key not in planned_keys:
            raise JobValidationError(
                [f"fault targets {key}, which is not part of the object package"]
            )
        try:
            times = int(f.get("lose_receipt_times", 1))
        except (TypeError, ValueError):
            raise JobValidationError(
                [f"fault {key}: 'lose_receipt_times' must be an integer"]
            )
        resolved_faults.append({"object_key": key, "lose_receipt_times": times})
    return resolved_faults


def _registration_diff(
    store: Store, job_id: str, planned: list[PlannedObject]
) -> tuple[list[PlannedObject], list[str]]:
    """Compare stored object rows with the resubmitted plan.

    Returns ``(missing, extra_keys)``: planned objects without a stored row,
    and stored keys that are absent from the resubmitted request. Existing
    rows are otherwise left untouched (their status/UID/attempts are kept).
    """
    stored_keys = {r.object_key for r in store.list_objects(job_id)}
    planned_by_key = {p.key: p for p in planned}
    missing = [p for p in planned if p.key not in stored_keys]
    extra = sorted(k for k in stored_keys if k not in planned_by_key)
    return missing, extra


def _conflict_error(job_id: str, details: list[str] | None = None) -> ValueError:
    msg = f"ticket {job_id} already exists with a different request body"
    if details:
        msg += ": " + "; ".join(details[:5])
    return ValueError(msg)


def _check_existing_compatible(
    existing: dict[str, Any],
    store: Store,
    job_id: str,
    planned: list[PlannedObject],
    req_hash: str,
) -> list[PlannedObject]:
    """Validate a resubmission against the stored ticket.

    Returns the planned objects whose rows are still missing. Raises
    ``ValueError`` (-> HTTP 409) when the content is genuinely different.

    A canonical request hash written by this service is authoritative,
    exactly as in the original contract. Tickets from older writers may
    carry a NULL/arbitrary hash; for those the object key-set is used as
    the compatibility proof: every stored key must be present in the
    resubmitted package.
    """
    stored_hash = existing.get("request_hash")
    hash_is_canonical = (
        isinstance(stored_hash, str) and bool(_HEX_HASH_RE.match(stored_hash))
    )

    if hash_is_canonical and stored_hash != req_hash:
        raise _conflict_error(job_id)

    missing, extra = _registration_diff(store, job_id, planned)
    if extra:
        raise _conflict_error(
            job_id,
            ["stored objects absent from new request: " + ", ".join(extra)],
        )

    # Legacy / interrupted ticket with no trustworthy canonical hash:
    # row-level key compatibility above proves the same original request.
    if stored_hash != req_hash:
        store.set_request_hash(job_id, req_hash)

    return missing


def _insert_missing_objects(
    store: Store, job_id: str, planned: list[PlannedObject]
) -> list[str]:
    stored_keys = {r.object_key for r in store.list_objects(job_id)}
    inserted: list[str] = []
    for p in planned:
        if p.key in stored_keys:
            # Never touch an existing row: status/target_uid/attempts survive.
            continue
        store.insert_object(
            job_id=job_id,
            seq=p.seq,
            key=p.key,
            api_version=p.api_version,
            kind=p.kind,
            namespace=p.namespace,
            name=p.name,
            source_uid=p.source_uid,
            owner_key=p.owner_key,
            manifest=p.manifest,
        )
        inserted.append(p.key)
    return inserted


def _ensure_fault_rules(
    store: Store, job_id: str, resolved_faults: list[dict[str, Any]]
) -> None:
    # The upsert keeps ``hit_count`` for an existing rule; it only (re)sets
    # lose_times. Missing rules are inserted with hit_count 0.
    for f in resolved_faults:
        store.add_fault_rule(job_id, f["object_key"], f["lose_receipt_times"])


def open_job(
    store: Store,
    target: SimulatedTarget,
    *,
    job_id: str | None,
    namespace: str | None,
    objects: list[Any],
    faults: list[dict[str, Any]] | None,
    auto_run: bool,
) -> tuple[dict[str, Any], bool]:
    """Create a ticket (or replay/repair an identical one) and maybe run it.

    Returns ``(job_view, newly_created)``. Raises JobValidationError or
    ValueError (ticket id reused with incompatible content / lock timeout).
    """
    # Validate and plan before taking the id lock or writing anything, so 400
    # packages never leave a registering ticket behind.
    ns, planned = plan_objects(namespace, objects)
    resolved_faults = resolve_faults(faults, planned)
    req_hash = request_hash(namespace, objects, resolved_faults)
    if not job_id:
        job_id = f"restore-{new_uid().replace('-', '')[:12]}"

    lock = _job_lock(job_id)
    if not lock.acquire(timeout=_OPEN_LOCK_TIMEOUT):
        raise ValueError(
            f"ticket {job_id} is being registered by another request; retry shortly"
        )

    created = False
    try:
        existing = store.get_job(job_id)

        if existing is None:
            try:
                store.create_job(
                    job_id=job_id,
                    namespace=ns,
                    status=JOB_REGISTERING,
                    request_hash=req_hash,
                    fault_config=resolved_faults,
                )
            except sqlite3.IntegrityError:
                # Defensive for multi-process races; in one process the
                # per-ticket lock already serializes same-id creators.
                existing = store.get_job(job_id)
                if existing is None:
                    raise
            else:
                existing = store.get_job(job_id)
                created = True

        assert existing is not None  # narrowed by create/re-read above

        missing = _check_existing_compatible(
            existing, store, job_id, planned, req_hash
        )

        # Registration / repair: objects first (in input seq), then fault rules.
        inserted_keys = _insert_missing_objects(store, job_id, planned)
        _ensure_fault_rules(store, job_id, resolved_faults)

        needs_visibility_flip = (
            created
            or existing.get("status") == JOB_REGISTERING
            or bool(missing)
            or bool(inserted_keys)
        )
        if needs_visibility_flip:
            # Registration (or repair of an interrupted/legacy ticket) is
            # complete: make the ticket queryable/executable.
            store.set_job_status(job_id, JOB_PENDING)

        if auto_run:
            # Re-enters this same RLock on the current thread. Every row the
            # pass can see is now registered.
            try_run_job(store, target, job_id)

        view = job_view(store, job_id)
        assert view is not None
        return view, created
    finally:
        lock.release()
