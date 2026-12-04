"""Confirmation/reconciliation behaviour for deferred, failed and withdrawn pushes.

These tests pin the rules from the failover brief:

* a withdrawal whose push was rejected must stay pending even if another
  endpoint (e.g. ``/readiness``) observes the *same values* on the node --
  confirmation is per node + validation name + applied generation;
* a late, lower-generation update must never revive a withdrawn value;
* an asynchronously applied (deferred) push is confirmed by reconciliation
  without rewriting the record;
* re-publishing the same version is a node-side ``noop`` and must not bump
  the node's record version counter;
* withdrawing the very last value follows exactly the same rules.
"""

from __future__ import annotations

import time

import httpx

from dnslib import DNSRecord, QTYPE


def _dns_values(node_rig, name: str) -> list[str]:
    q = DNSRecord.question(name, "TXT")
    raw = q.send("127.0.0.1", node_rig.dns_port, timeout=1.0)
    reply = DNSRecord.parse(raw)
    return sorted(
        b"".join(rr.rdata.data).decode() for rr in reply.rr if rr.rtype == QTYPE.TXT
    )


def _add(client, order_id, name, value):
    r = client.post(
        "/orders",
        json={"order_id": order_id, "name": name, "txt_value": value},
    )
    assert r.status_code == 201, r.text
    return r.json()


def _ready(client, order_id):
    r = client.get(f"/orders/{order_id}/readiness")
    assert r.status_code == 200, r.text
    return r.json()


def _wait_until(predicate, timeout=3.0, interval=0.05):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        last = predicate()
        if last:
            return last
        time.sleep(interval)
    return last


def _node_state(client, node_id):
    state = client.get("/state").json()
    return next(n for n in state["nodes"] if n["id"] == node_id)


def _desired_generation(client, name):
    return client.get("/state").json()["desired"][name]["generation"]


def test_delayed_add_then_rejected_withdrawal_is_not_skipped(rig):
    """Headline scenario: deferred add-B, rejected withdrawal, false confirm.

    ns2 must not be treated as converged just because its *values* happen to
    match while its applied generation is still old; ``/publish`` after
    recovery must deliver the withdrawal, and the late add must not revive B.
    """
    ns1, ns2, client = rig["ns1"], rig["ns2"], rig["client"]
    name = "_acme-challenge.headline.example.com"

    _add(client, "h1", name, "txt-A")
    assert _dns_values(ns1, name) == ["txt-A"]
    assert _dns_values(ns2, name) == ["txt-A"]

    # The add-B update is accepted late by ns2.
    ns2.inject_delay(600)
    _add(client, "h2", name, "txt-B")
    assert _dns_values(ns1, name) == ["txt-A", "txt-B"]
    assert _dns_values(ns2, name) == ["txt-A"]  # gen-2 push still deferred

    # B's order closes; ns2 also refuses the withdrawal push.
    ns2.inject_fail(after=0)
    r = client.post("/orders/h2/close")
    assert r.status_code == 200, r.text
    assert _dns_values(ns1, name) == ["txt-A"]
    assert _dns_values(ns2, name) == ["txt-A"]

    # The node recovers (the deferred gen-2 timer is still pending).
    ns2.inject_fail(after=-1)
    ns2.inject_delay(0)

    # Readiness still judges verifiability from real DNS answers: A is served
    # by both nodes, so the still-open order h1 remains verifiable -- but that
    # must NOT double as a generation confirmation for ns2.
    r = _ready(client, "h1")
    assert r["ready"] is True, r
    assert r["missing_nodes"] == []

    target_gen = _desired_generation(client, name)
    ns2_view = _node_state(client, "ns2")
    assert ns2_view["confirmed"][name]["generation"] != target_gen
    assert ns2_view["confirmed"][name]["values"] != ["txt-A"] or (
        ns2_view["confirmed"][name]["generation"] != target_gen
    )

    # /publish must补齐 (deliver) the pending withdrawal instead of skipping it.
    published = client.post("/publish").json()
    assert name in published, "withdrawal was wrongly treated as already confirmed"
    assert published[name]["nodes"]["ns2"]["ok"] is True

    # Now let the late gen-2 (add-B) timer land: it has to lose as stale and
    # B must never come back on either node.
    time.sleep(0.8)
    assert _dns_values(ns1, name) == ["txt-A"]
    assert _dns_values(ns2, name) == ["txt-A"], "late update resurrected txt-B"

    ns2_view = _node_state(client, "ns2")
    assert ns2_view["confirmed"][name] == {"values": ["txt-A"], "generation": target_gen}

    # Once converged, further publishes have nothing to send.
    assert client.post("/publish").json() == {}


def test_withdraw_last_value_uses_same_confirmation_rules(rig):
    """Emptying a name (last order closed) is confirmed by generation too."""
    ns1, ns2, client = rig["ns1"], rig["ns2"], rig["client"]
    name = "_acme-challenge.lastvalue.example.com"

    _add(client, "w1", name, "only-value")

    ns2.inject_fail(after=0)
    client.post("/orders/w1/close")
    assert _dns_values(ns1, name) == []
    assert _dns_values(ns2, name) == ["only-value"]

    ns2.inject_fail(after=-1)
    # Readiness of the closed order must not falsely confirm ns2 either.
    r = _ready(client, "w1")
    assert r["ready"] is False
    target_gen = _desired_generation(client, name)
    assert _node_state(client, "ns2")["confirmed"][name]["generation"] != target_gen

    client.post("/publish")
    assert _dns_values(ns2, name) == []
    assert _node_state(client, "ns2")["confirmed"][name] == {
        "values": [],
        "generation": target_gen,
    }
    assert client.post("/publish").json() == {}


def test_deferred_apply_is_confirmed_without_rewriting_record(rig):
    """An asynchronously landed push is picked up by reconciliation; the node
    record must not be rewritten (no version bump) when convergence is merely
    confirmed afterwards."""
    ns1, ns2, client = rig["ns1"], rig["ns2"], rig["client"]
    name = "_acme-challenge.async-landing.example.com"

    ns2.inject_delay(400)
    _add(client, "a1", name, "async-value")
    assert _dns_values(ns1, name) == ["async-value"]
    assert _dns_values(ns2, name) == []

    health = httpx.get(f"{ns2.api_url}/health", timeout=2).json()
    version_while_pending = health["version"]

    # Wait for the deferred apply to land, without any planner re-push.
    assert _wait_until(lambda: _dns_values(ns2, name) == ["async-value"])
    target_gen = _desired_generation(client, name)

    # Readiness reconciles against the node's real applied generation.
    r = _ready(client, "a1")
    assert r["ready"] is True, r
    assert _node_state(client, "ns2")["confirmed"][name] == {
        "values": ["async-value"],
        "generation": target_gen,
    }

    # Nothing left to publish: the node must not be touched again.
    assert client.post("/publish").json() == {}
    health = httpx.get(f"{ns2.api_url}/health", timeout=2).json()
    assert health["version"] == version_while_pending + 1  # only the deferred apply itself


def test_node_republish_same_version_is_noop_and_keeps_version(rig):
    """Re-pushing an identical generation must not rewrite the record or
    increment the node's version counter."""
    ns2 = rig["ns2"]
    name = "_acme-challenge.noop.example.com"

    def push(values, gen):
        return httpx.post(
            f"{ns2.api_url}/zone",
            json={"name": name, "values": values, "ttl": 300, "generation": gen},
            timeout=2,
        ).json()

    first = push(["v1"], 7)
    assert first["status"] == "applied"
    assert first["generation"] == 7
    version = first["version"]

    second = push(["v1"], 7)
    assert second["status"] == "noop", second
    assert second["generation"] == 7
    assert second["version"] == version, "noop republish bumped the node version"

    # A new generation with the same values advances generation tracking but
    # also leaves the record and version counter alone.
    third = push(["v1"], 8)
    assert third["status"] == "noop", third
    assert third["version"] == version
    assert httpx.get(f"{ns2.api_url}/zone", timeout=2).json()["zones"][name + "."][
        "generation"
    ] == 8

    # An older generation is still rejected afterwards.
    stale = push(["v1"], 6)
    assert stale["status"] == "stale"
    assert stale["version"] == version


def test_publish_after_recovery_delivers_pending_without_retry(rig):
    """Plain /publish (not /retry) must reconcile a node that was failing."""
    ns1, ns2, client = rig["ns1"], rig["ns2"], rig["client"]
    name = "_acme-challenge.recover.example.com"

    _add(client, "p1", name, "recover-value")
    ns2.inject_fail(after=0)
    _add(client, "p2", name, "second-value")
    assert _dns_values(ns1, name) == ["recover-value", "second-value"]
    assert _dns_values(ns2, name) == ["recover-value"]

    ns2.inject_fail(after=-1)
    published = client.post("/publish").json()
    assert name in published
    assert published[name]["nodes"]["ns2"]["ok"] is True
    assert _dns_values(ns2, name) == ["recover-value", "second-value"]
    assert _ready(client, "p2")["ready"] is True


def test_late_lower_generation_cannot_revive_withdrawn_value(rig):
    """End-to-end ordering guard after a withdrawal has been confirmed."""
    ns1, ns2, client = rig["ns1"], rig["ns2"], rig["client"]
    name = "_acme-challenge.revive.example.com"

    _add(client, "k1", name, "keep")
    _add(client, "k2", name, "drop")
    gen_add = _desired_generation(client, name)
    client.post("/orders/k2/close")
    gen_withdraw = _desired_generation(client, name)
    assert gen_withdraw > gen_add
    assert _dns_values(ns2, name) == ["keep"]

    # Simulate a delayed pre-withdrawal update reaching ns2 afterwards.
    late = httpx.post(
        f"{ns2.api_url}/zone",
        json={
            "name": name,
            "values": ["drop", "keep"],
            "ttl": 300,
            "generation": gen_add,
        },
        timeout=2,
    ).json()
    assert late["status"] == "stale", late
    assert _dns_values(ns2, name) == ["keep"]
    assert _node_state(client, "ns2")["confirmed"][name]["generation"] == gen_withdraw
