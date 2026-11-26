"""Regression tests for ticket registration / contention / legacy repair.

Covers the four scenarios from the fix brief:

* submit vs retry interleaving: a ticket is invisible and not executable
  until every object row and every fault rule is registered;
* same-id contention: identical bodies converge on one complete ticket,
  incompatible bodies get 409;
* interrupted registration: after a "restart" (new app/Store on the same DB
  file), resubmitting the original ticket number repairs it;
* legacy half-written tickets (owner row committed before child rows):
  resubmission inserts missing objects/rules first, then restores, while
  preserving existing target UIDs, object attempts and fault hit counts.
"""
from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor

import pytest
from fastapi.testclient import TestClient

from app.db import Store
from app.main import create_app
from app.restore import request_hash
from tests.factories import dep_rs_pod, status_map

JOB = "interleave-1"


def _payload(job_id: str = JOB, **over):
    p = {
        "job_id": job_id,
        "namespace": "shop",
        "objects": dep_rs_pod(),
    }
    p.update(over)
    return p


# --------------------------------------------------------------------------- #
# Registration gating / submit-retry interleaving
# --------------------------------------------------------------------------- #


def test_ticket_hidden_and_not_runnable_until_objects_registered(client, monkeypatch):
    orig_insert = Store.insert_object
    first_inserted = threading.Event()
    release = threading.Event()

    def gated_insert(self, **kwargs):
        orig_insert(self, **kwargs)
        if kwargs.get("job_id") == JOB and kwargs.get("key") == "Deployment/web":
            first_inserted.set()
            assert release.wait(timeout=5)

    monkeypatch.setattr(Store, "insert_object", gated_insert)

    result: dict = {}

    def submit():
        result["resp"] = client.post("/api/restore-jobs", json=_payload())

    t = threading.Thread(target=submit)
    t.start()
    try:
        assert first_inserted.wait(timeout=5), "registration did not reach first insert"

        # Not queryable yet ...
        assert client.get(f"/api/restore-jobs/{JOB}").status_code == 404
        ids = [j["job_id"] for j in client.get("/api/restore-jobs").json()]
        assert JOB not in ids

        # ... and not executable: retry is rejected, no partial restore ran.
        retry = client.post(f"/api/restore-jobs/{JOB}/retry")
        assert retry.status_code == 409, retry.text
        assert client.get("/api/target/objects").json() == []
    finally:
        release.set()
    t.join(timeout=10)

    resp = result["resp"]
    assert resp.status_code == 201, resp.text
    body = resp.json()
    assert body["status"] == "completed", body
    assert len(body["objects"]) == 3

    got = client.get(f"/api/restore-jobs/{JOB}")
    assert got.status_code == 200
    assert len(got.json()["objects"]) == 3
    assert len(client.get("/api/target/objects").json()) == 3


def test_ticket_hidden_until_fault_rules_registered(client, monkeypatch):
    entered = threading.Event()
    release = threading.Event()
    orig_add_rule = Store.add_fault_rule

    def gated_rule(self, job_id, match_key, lose_times):
        if job_id == JOB:
            entered.set()
            assert release.wait(timeout=5)
        return orig_add_rule(self, job_id, match_key, lose_times)

    monkeypatch.setattr(Store, "add_fault_rule", gated_rule)

    result: dict = {}

    def submit():
        result["resp"] = client.post(
            "/api/restore-jobs",
            json=_payload(faults=[{"object_key": "Deployment/web", "lose_receipt_times": 1}]),
        )

    t = threading.Thread(target=submit)
    t.start()
    try:
        assert entered.wait(timeout=5)
        # All object rows are there, but the fault rule is not: still gated.
        raw = client.app.state.store
        assert len(raw.list_objects(JOB)) == 3
        assert client.get(f"/api/restore-jobs/{JOB}").status_code == 404
        assert client.post(f"/api/restore-jobs/{JOB}/retry").status_code == 409
    finally:
        release.set()
    t.join(timeout=10)

    assert result["resp"].status_code == 201
    # The registered fault rule fires once, so the first pass is incomplete.
    body = result["resp"].json()
    assert body["status"] == "incomplete", body
    assert status_map(body)["Deployment/web"]["status"] == "receipt_lost"
    rules = client.app.state.store.list_fault_rules(JOB)
    assert [(r["match_key"], r["lose_times"]) for r in rules] == [("Deployment/web", 1)]

    # Retry adopts by provenance and finishes the chain.
    retry = client.post(f"/api/restore-jobs/{JOB}/retry")
    assert retry.status_code == 200
    assert retry.json()["status"] == "completed"


# --------------------------------------------------------------------------- #
# Same-id contention
# --------------------------------------------------------------------------- #


def test_concurrent_identical_submissions_get_one_complete_ticket(client):
    body = _payload(job_id="race-same", auto_run=False)
    n = 8
    barrier = threading.Barrier(n)

    def post(_i):
        barrier.wait()
        r = client.post("/api/restore-jobs", json=body)
        return r.status_code, r.json()

    with ThreadPoolExecutor(max_workers=n) as pool:
        results = list(pool.map(post, range(n)))

    codes = [code for code, _ in results]
    assert sorted(codes).count(201) == 1, codes
    assert all(code == 200 or code == 201 for code in codes), codes
    for _, view in results:
        assert view["job_id"] == "race-same"
        assert len(view["objects"]) == 3
        assert {o["object_key"] for o in view["objects"]} == {
            "Deployment/web",
            "ReplicaSet/web-rs",
            "Pod/web-pod",
        }

    # One row set, one ticket.
    assert client.get("/api/restore-jobs/race-same").status_code == 200


def test_concurrent_same_id_different_bodies_conflict(client):
    # Deterministic winner first.
    first = client.post("/api/restore-jobs", json=_payload(job_id="race-diff"))
    assert first.status_code == 201

    different = {
        "job_id": "race-diff",
        "namespace": "shop",
        "objects": [
            {"apiVersion": "v1", "kind": "ConfigMap",
             "metadata": {"name": "totally-different", "namespace": "shop"}}
        ],
    }
    n = 6
    barrier = threading.Barrier(n)

    def post(i):
        barrier.wait()
        payload = _payload(job_id="race-diff") if i % 2 == 0 else different
        r = client.post("/api/restore-jobs", json=payload)
        return i, r.status_code

    with ThreadPoolExecutor(max_workers=n) as pool:
        results = list(pool.map(post, range(n)))

    for i, code in results:
        if i % 2 == 0:
            assert code == 200, (i, code)
        else:
            assert code == 409, (i, code)


# --------------------------------------------------------------------------- #
# Interrupted registration + restart
# --------------------------------------------------------------------------- #


def test_interrupted_registration_is_hidden_then_repairable_after_restart(
    db_path, monkeypatch
):
    app1 = create_app(db_path, resume_stale=False)
    with TestClient(app1) as c1:
        orig_insert = Store.insert_object
        calls = {"n": 0}

        def flaky_insert(self, **kwargs):
            orig_insert(self, **kwargs)
            if kwargs.get("job_id") == "crash-reg":
                calls["n"] += 1
                if calls["n"] == 2:
                    raise RuntimeError("simulated process kill after committed row")

        monkeypatch.setattr(Store, "insert_object", flaky_insert)
        with pytest.raises(Exception):
            c1.post("/api/restore-jobs", json=_payload(job_id="crash-reg"))

    # New process/app on the same SQLite file ("docker compose restart").
    app2 = create_app(db_path, resume_stale=True)
    with TestClient(app2) as c2:
        store2: Store = app2.state.store
        # Left in internal registering state with a partial row prefix; startup
        # must not auto-run it.
        assert store2.get_job("crash-reg")["status"] == "registering"
        assert len(store2.list_objects("crash-reg")) == 2
        assert c2.get("/api/restore-jobs/crash-reg").status_code == 404

        # Resubmit the original request with the same ticket number.
        r = c2.post("/api/restore-jobs", json=_payload(job_id="crash-reg"))
        assert r.status_code == 200, r.text
        body = r.json()
        assert body["status"] == "completed", body
        assert len(body["objects"]) == 3
        st = status_map(body)
        assert st["Pod/web-pod"]["status"] == "created"

        target = c2.get("/api/target/objects").json()
        assert len(target) == 3
        pod = [o for o in target if o["kind"] == "Pod"][0]
        rs_uid = st["ReplicaSet/web-rs"]["target_uid"]
        assert pod["manifest"]["metadata"]["ownerReferences"][0]["uid"] == rs_uid


# --------------------------------------------------------------------------- #
# Legacy half-written ticket repair + preservation
# --------------------------------------------------------------------------- #


def _seed_legacy_owner_only(db_path: str, *, canonical_hash: bool) -> dict:
    """Old writer: job row + owner row only, owner already created once."""
    body = dep_rs_pod()
    faults = [{"object_key": "Deployment/web", "lose_receipt_times": 3}]
    req_hash = request_hash("shop", body, faults) if canonical_hash else None

    store = Store(db_path)
    store.create_job(
        job_id="legacy-1",
        namespace="shop",
        # The racing retry finalized the owner-only prefix as completed.
        status="completed",
        request_hash=req_hash,
        fault_config=faults,
    )
    from app.restore import plan_objects

    _, planned = plan_objects("shop", body)
    owner = planned[0]  # Deployment/web, ordered first in the backup
    store.insert_object(
        job_id="legacy-1", seq=owner.seq, key=owner.key,
        api_version=owner.api_version, kind=owner.kind,
        namespace=owner.namespace, name=owner.name,
        source_uid=owner.source_uid, owner_key=owner.owner_key,
        manifest=owner.manifest,
    )
    store.update_object(
        "legacy-1", "Deployment/web",
        status="created", target_uid="legacy-owner-uid",
    )
    store._conn.execute("UPDATE objects SET attempts=9 WHERE job_id='legacy-1'")
    store._conn.commit()

    # Rule already consumed twice; hit_count must survive the repair.
    store.add_fault_rule("legacy-1", "Deployment/web", 3)
    store._conn.execute(
        "UPDATE fault_rules SET hit_count=2 WHERE job_id='legacy-1'"
    )
    store._conn.commit()

    # Target side owner object with the preserved UID + this ticket provenance.
    store.target_insert({
        "kind": "Deployment", "namespace": "shop", "name": "web",
        "api_version": "apps/v1", "uid": "legacy-owner-uid",
        "resource_version": "7",
        "manifest": {
            "apiVersion": "apps/v1", "kind": "Deployment",
            "metadata": {
                "name": "web", "namespace": "shop",
                "uid": "legacy-owner-uid",
                "annotations": {
                    "restore.example.io/job-id": "legacy-1",
                    "restore.example.io/object-key": "Deployment/web",
                },
            },
        },
        "provenance_job": "legacy-1",
        "provenance_key": "Deployment/web",
    })
    store.close()
    return {"body": body, "faults": faults}


@pytest.mark.parametrize("canonical_hash", [True, False])
def test_legacy_owner_only_ticket_is_completed_on_repost(db_path, canonical_hash):
    seed = _seed_legacy_owner_only(db_path, canonical_hash=canonical_hash)

    app = create_app(db_path, resume_stale=False)
    with TestClient(app) as c:
        r = c.post(
            "/api/restore-jobs",
            json={
                "job_id": "legacy-1",
                "namespace": "shop",
                "objects": seed["body"],
                "faults": seed["faults"],
            },
        )
        assert r.status_code == 200, r.text
        body = r.json()
        assert body["status"] == "completed", body
        assert len(body["objects"]) == 3
        st = status_map(body)

        # Preserved: same target UID and the original attempt count.
        owner = st["Deployment/web"]
        assert owner["target_uid"] == "legacy-owner-uid"
        assert owner["attempts"] == 9
        assert owner["status"] in ("created", "adopted")

        # Missing child rows were inserted and then restored.
        rs = st["ReplicaSet/web-rs"]
        pod = st["Pod/web-pod"]
        assert rs["status"] == "created" and rs["target_uid"]
        assert pod["status"] == "created"
        assert pod["attempts"] == 1

        # Fault used-count survived; lose_times matches the original request.
        rule = c.app.state.store.list_fault_rules("legacy-1")[0]
        assert rule["hit_count"] == 2
        assert rule["lose_times"] == 3

        # No duplicate owner target object; child refs rewritten properly.
        target = c.get("/api/target/objects", params={"namespace": "shop"}).json()
        assert len(target) == 3
        deps = [o for o in target if o["kind"] == "Deployment"]
        assert len(deps) == 1 and deps[0]["uid"] == "legacy-owner-uid"
        rs_obj = [o for o in target if o["kind"] == "ReplicaSet"][0]
        assert rs_obj["manifest"]["metadata"]["ownerReferences"][0]["uid"] == (
            "legacy-owner-uid"
        )
        pod_obj = [o for o in target if o["kind"] == "Pod"][0]
        assert pod_obj["manifest"]["metadata"]["ownerReferences"][0]["uid"] == rs["target_uid"]


def test_legacy_ticket_different_body_still_conflicts(db_path):
    _seed_legacy_owner_only(db_path, canonical_hash=True)
    app = create_app(db_path, resume_stale=False)
    with TestClient(app) as c:
        r = c.post(
            "/api/restore-jobs",
            json={
                "job_id": "legacy-1",
                "namespace": "shop",
                "objects": [
                    {"apiVersion": "v1", "kind": "ConfigMap",
                     "metadata": {"name": "unrelated", "namespace": "shop"}}
                ],
            },
        )
        assert r.status_code == 409
        # Failed conflict must not have mutated the preserved rows.
        store: Store = app.state.store
        assert len(store.list_objects("legacy-1")) == 1
        assert store.list_objects("legacy-1")[0].attempts == 9


def test_legacy_target_with_annotation_only_provenance_is_adopted(db_path):
    seed = _seed_legacy_owner_only(db_path, canonical_hash=False)
    # Simulate a raw old-DB seed: indexed provenance columns missing, only the
    # manifest annotation stamps identify the object as this ticket's.
    store = Store(db_path)
    # Raw old-DB seed: indexed provenance columns missing, only the manifest
    # annotation stamps identify the object as this ticket's.
    store._conn.execute(
        "UPDATE target_objects SET provenance_job=NULL, provenance_key=NULL "
        "WHERE kind='Deployment' AND name='web'"
    )
    store._conn.commit()
    store.close()

    app = create_app(db_path, resume_stale=False)
    with TestClient(app) as c:
        r = c.post(
            "/api/restore-jobs",
            json={
                "job_id": "legacy-1",
                "namespace": "shop",
                "objects": seed["body"],
                "faults": seed["faults"],
            },
        )
        assert r.status_code == 200, r.text
        st = status_map(r.json())
        owner = st["Deployment/web"]
        assert owner["status"] in ("created", "adopted")
        assert owner["target_uid"] == "legacy-owner-uid"
        assert owner["attempts"] == 9
        assert r.json()["status"] == "completed"
