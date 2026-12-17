"""End-to-end extended control API checks using only an isolated offline instance."""
from contextlib import closing
from http.client import HTTPConnection
import json
from pathlib import Path
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "plugin-kit"))
from smoke import Instance, LOOPBACK, EXAMPLES, eventually, check


def exercise_references(app, call):
    """Use a real, local Python package. Two instances share the same schema."""
    manifest = json.loads((EXAMPLES / "counter.json").read_text(encoding="utf-8"))
    manifest["settings_schema"]["properties"].update(model={"type": "string"}, chain={"type": "array"})
    fields = manifest["ui_schema"]["pages"][0]["groups"][0]["fields"]
    fields.extend([{"key": "model", "label": "Model", "widget": "model-picker", "source": "pcs"},
                   {"key": "chain", "label": "Route", "widget": "route-editor", "source": "pcs"}])
    path = app.root / "catalog.json"
    path.write_text(json.dumps(manifest), encoding="utf-8")
    target = app.root / "catalog.pcsp"
    sha = app.cli("pack", path, EXAMPLES / "counter.py", target, "--sdk")["sha256"]
    app.cli("install", target, "--sha256", sha)
    bundle = call("config/bundle")
    catalog = bundle["parsed"]["models"]
    source = catalog["models"][0]["id"]
    extra = dict(catalog["models"][0], id="catalog_test", display_name="Initial")
    catalog["models"].append(extra)
    version = call("config/models", {"expected_version": bundle["version"],
                                     "structured": catalog}, "PUT")["version"]
    for name, pick in (("linked", "catalog_test"), ("unrelated", source)):
        options = app.root / f"{name}.json"
        options.write_text(json.dumps({"model": pick, "chain": [pick]}), encoding="utf-8")
        app.cli("enable", name, "--sha256", sha, "--trust-code", "--arena", "private",
                "--action", "read", "--settings", options)
    active = {"linked": sha, "unrelated": sha}
    start = app.expect(active)
    path = "plugins/instances/linked/settings"
    draft = call(path)
    extra["display_name"] = "Published"
    update = {"expected_version": version, "structured": catalog}
    validate = lambda: call("config/validate", {"target": "models", "structured": catalog})
    preview = validate()
    check(preview["valid"] and {(r["instance"], r["field"], r["change"])
          for r in preview["plugin_impacts"]} == {("linked", k, "changed") for k in ("model", "chain")},
          "reverse model and route dependencies")
    call("config/models", update, "PUT", 409)
    update["plugin_confirmation"] = preview["plugin_confirmation"]
    extra["display_name"] = "Different draft"
    call("config/models", update, "PUT", 409)
    extra["display_name"] = "Published"
    version = call("config/models", update, "PUT")["version"]
    after = app.expect(active, changed={"linked": start["linked"]})
    check(after["unrelated"] == start["unrelated"], "unrelated instance restarted")
    call(path, {"revision": draft["revision"], "settings": draft["settings"], "confirm": True}, "PUT", 409)
    catalog["models"].pop()
    preview = validate()
    check(not preview["valid"] and preview["plugin_confirmation"] is None and
          all(r["change"] == "removed" for r in preview["plugin_impacts"]), "unbound deletion")
    remove = {"expected_version": version, "structured": catalog}
    call("config/models", remove, "PUT", 409)
    draft = call(path)
    call(path, {"revision": draft["revision"], "settings": {"model": source, "chain": [source]},
                "confirm": True}, "PUT")
    check(not validate()["plugin_impacts"], "rebound references")
    call("config/models", remove, "PUT")
    check(app.expect(active, changed={"linked": after["linked"]})["unrelated"] == start["unrelated"],
          "unrelated process changed during removal")
    print("PASS catalog preview, stale approvals, deletion guard, remap, selective reload")


def exercise(app, binary):
    def call(path, data=None, method=None, expected=200, auth=True):
        headers = {"Content-Type": "application/json"}
        if auth:
            headers["Authorization"] = "Bearer " + app.token
        with closing(HTTPConnection(LOOPBACK, app.port, timeout=10)) as client:
            client.request(method or ("GET" if data is None else "POST"), "/api/v1/" + path,
                           None if data is None else json.dumps(data), headers)
            response = client.getresponse()
            raw = response.read()
            check(response.status == expected, f"{path} returned {response.status}, expected {expected}")
            check(app.token.encode() not in raw, "control credential surfaced")
            return json.loads(raw) if raw else {}

    with app.running(binary):
        # Reproduce the two writes of http.client with a scheduling gap.
        # The rejected request must still return an HTTP status on Windows.
        with closing(HTTPConnection(LOOPBACK, app.port, timeout=3)) as split:
            split.putrequest("POST", "/api/v1/memory/recall")
            split.putheader("Authorization", "Bearer " + app.token)
            split.putheader("Content-Type", "text/plain")
            split.putheader("Content-Length", "2")
            split.endheaders()
            time.sleep(0.008)
            split.send(b"{}")
            response = split.getresponse()
            check(response.status == 415 and not response.read(), "split request lost rejection")
        print("PASS split header/body rejection with status preserved")
        for path in ("memory/graph", "billing/query", "telemetry/query"):
            call(path, {}, expected=401, auth=False)
        check(call("telemetry/settings")["retention_hours"] == 24, "default retention")
        check(len(call("billing/rates")["support"]) == 20, "provider coverage")
        rate = {"provider_id": "sample", "model_id": "example", "currency": "USD",
                "version": "manual-1", "prices": {"input": 0.15, "output": 0.5}}
        price = {"revision": 0, "rates": [rate]}
        check(call("billing/rates", price, "PUT")["revision"] == 1, "price revision")
        call("billing/rates", price, "PUT", 409)
        private = {"arena_key": "private"}
        info = dict(private, content="instrumental-314 house", entity_ids=["ent_principal"], disclosure="sealed")
        eid = call("memory/episodes", info)["episode_id"]
        call("memory/graph", {"arena_key": "public", "episode_id": eid}, expected=404)
        call(f"memory/episodes/{eid}/disclosure", {"tier": "discretionary"}, "PUT")
        revision = dict(info, content="instrumental-314 garden", reason="fixture only")
        new_id = call(f"memory/episodes/{eid}/revisions", revision)["episode_id"]
        call(f"memory/episodes/{eid}/revisions", revision, expected=409)
        graph = call("memory/graph", dict(private, include_invalidated=True, include_similarity=True))
        check({eid, new_id} <= {x["episode_id"] for x in graph["episodes"]}, "revision history")
        check({"revision", "entity"} <= {x["kind"] for x in graph["edges"]}, "missing graph edges")
        check("instrumental-314" not in str(call("memory/graph", {"arena_key": "public"})), "scope")
        print("PASS manual memory, graph, disclosure, revision conflict, arena isolation")
        call("control/percept", dict(private, content="instrumental-314 garden?"), expected=202)

        def observed():
            events = call("telemetry/query", {"limit": 200})["events"]
            kinds = {e["kind"] for e in events}
            return events if {"PlanningMemory","ConsciousWaveBroadcast","OutcomeVerified","ModelCallTrace"} <= kinds else None

        events = eventually("planning, broadcast and completion", observed, timeout=30)
        check("instrumental-314" not in str(events), "history contains message text")
        plan = next(e for e in events if e["kind"] == "PlanningMemory")
        check(any(e["wave_id"] == plan["wave_id"] and e["kind"] == "ConsciousWaveBroadcast" for e in events),
              "broadcast not correlated")
        request_id = plan["logical_id"]
        check(request_id and request_id == plan["details"]["logical_id"], "no planning request ID")
        request = {"run_id": plan["run_id"], "logical_id": request_id}
        correlated = call("telemetry/query", request)["events"]
        check(sorted(e["kind"] for e in correlated) == ["ModelCallTrace", "PlanningMemory"],
              "planning evidence and inference split across logical requests")
        planner = next(e for e in correlated if e["kind"] == "ModelCallTrace")
        check(planner["details"]["task_role"] == "executive_planner" and planner["task_id"] is None
              and all(planner[k] == plan[k] for k in ("run_id", "wave_id", "trigger_seq", "arena_key")),
              "wrong planner provenance")
        billed = call("billing/query", request)["attempts"]
        check(len(billed) == 1 and billed[0]["attempt_id"] == planner["attempt_id"], "planner billing mismatch")
        # The deterministic offline judge explicitly sets needs_deep_recall=false.
        # Exercise the positive retrieval separately. An inspected hit must never
        # appear as planning evidence just because its time is nearby.
        hits = call("memory/recall", dict(private, query="instrumental-314 garden"))["hits"]
        check(new_id in {h["episode_id"] for h in hits} and eid not in {h["episode_id"] for h in hits},
              "active revised memory not retrievable")
        check(plan["details"]["recalled"] == plan["details"]["compiled"] == [],
              "invented a deep recall for the offline fallback")
        bill = call("billing/query", {"limit": 1})
        check(bill["summary"]["offline"] > 0 and not bill["summary"]["totals"], "mock counted as spend")
        check(bill["next_cursor"] is not None, "no pagination")
        attempt = bill["attempts"][0]
        item = call("telemetry/query", {"attempt_id": attempt["attempt_id"]})["events"]
        check(len(item) == 1 and item[0]["event_id"] == attempt["event_id"], "attempt linkage")
        print("PASS actual planning context, signed broadcast, attempt IDs, offline billing and privacy")

    with app.running(binary):
        found = call("telemetry/query", {"run_id": plan["run_id"], "kind": "PlanningMemory"})["events"]
        check(any(e["event_id"] == plan["event_id"] for e in found), "lost history")
        check(call("billing/rates")["rates"] == [rate], "lost price version")
        call(f"memory/episodes/{new_id}/invalidate", {"reason": "obsolete"})
        check("obsolete" in str(call("memory/graph", dict(private, include_invalidated=True))), "audit")
        clear = {"revision": 0, "retention_hours": 0}
        call("telemetry/settings", clear, "PUT")
        call("telemetry/settings", clear, "PUT", 409)
        check(not call("telemetry/query", {})["events"], "disabled history")
        check(not call("billing/query", {})["attempts"], "disabled billing")
    with app.running(binary):
        check(call("telemetry/settings")["retention_hours"] == 0, "retention reset")
        check(not call("telemetry/query", {})["events"], "unexpected history after restart")
        exercise_references(app, call)
    check(not list(app.root.rglob("*.telemetry.jsonl*")), "raw JSONL outside debug mode")
    print("PASS history and tariff persistence, invalidation audit, retention CAS, opt-out across restart")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="PCS control ") as tmp:
        exercise(Instance(Path(tmp)), Path(sys.argv[1]).resolve(strict=True))
