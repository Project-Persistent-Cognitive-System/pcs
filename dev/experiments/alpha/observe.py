"""Observe two short synthetic episodes on a real host and fixed local model.

The private output contains original synthetic requests and replies. The
summary links decision events to host evidence without exporting their text.
"""
import argparse
from contextlib import contextmanager
from functools import partial
import hashlib
from http.server import ThreadingHTTPServer
import io
import json
import math
from pathlib import Path
import threading

import agency_window
import audit
from audit import require
import discrepancy
import evolution
import local


CASES = ("swifts-known", "lantern-open")
SECONDS = 78
REVIEW = ["adopt", "reason"]


class Capture(evolution.Observed):
    """Keep the accepted request body, never headers, through the existing observer."""

    def do_POST(self):
        size = int(self.headers.get("Content-Length", "0"))
        if not 0 < size <= 2**20 or self.headers.get("Authorization") != "Bearer " + self.server.key:
            self.send_error(400)
            return
        original = self.rfile
        raw = original.read(size)
        try:
            self.rfile = io.BytesIO(raw)
            super().do_POST()
            digest = hashlib.sha256(raw).hexdigest()
            if any(o["sha256"] == digest and o["fields"] == REVIEW for o in self.server.observed):
                self.server.requests[digest] = raw
        finally:
            self.rfile = original


@contextmanager
def observer(service):
    with ThreadingHTTPServer((local.LOOPBACK, 0), Capture) as server:
        server.model_port, server.key = service
        server.observed, server.requests = [], {}
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            yield server
        finally:
            server.shutdown()
            thread.join()


def only(rows, label):
    values = list(rows)
    require(len(values) == 1, f"{label}: expected one, found {len(values)}")
    return values[0]


def by_trigger(e):
    return e["run_id"], e["arena_key"], e["trigger_seq"]


def decision_rows(t, captures):
    events = t["events"]
    agency = t["state"]["mind"]["agency"]
    decisions = sorted((e for e in events if e["kind"] == "AgencyDecision"),
                       key=lambda e: (e["at_ms"], e["details"]["disposition"] != "offered"))
    require(decisions, "no agency events")
    origins = {by_trigger(e): e for e in events if e["kind"] == "PerceptStamped"}
    started = min(e["at_ms"] for e in origins.values() if e["details"]["origin_class"] == "External")
    output = []
    seen = set()
    originals = {}

    def retained(event):
        return only((x for x in agency["recent_decisions"] if x["wave_id"] == event["wave_id"]
                     and x["arena_key"] == event["arena_key"]), "retained note")

    for e in decisions:
        d, trigger = e["details"], by_trigger(e)
        for k in ("arena_key", "trigger_seq", "wave_id"):
            require(e[k] == d[k], "inconsistent decision identity")
        require(not ({"note", "topic", "reason", "purpose", "stop_when"} & d.keys()), "private text in history")
        origin = origins[trigger]
        external = origin["details"]["origin_class"] == "External"
        require(external == (d["source"] == "observation"), "wrong decision origin")
        row = dict(seq=e["trigger_seq"], source=d["source"], disposition=d["disposition"],
                   trigger_ms=origin["at_ms"] - started, decision_ms=e["at_ms"] - started,
                   proposed=d["proposed"], actions=d["action_count"])
        output.append(row)
        if d["disposition"] == "offered":
            require(not external and e["wave_id"] is None, "offer was treated as a broadcast")
            if (score := d.get("competition")) is not None:
                require(all(math.isfinite(score[k]) and score[k] >= 0 for k in
                            ("value", "alternative", "effort", "switching"))
                        and score["value"] > 0 and score["value"] >= score["alternative"]
                        and score["candidates"] > 0, "incoherent arbitration")
                row["competition"] = score
            continue
        same = [x for x in events if audit.wave_request(x) == audit.wave_request(e)]
        broadcast = only((x for x in same if x["kind"] == "ConsciousWaveBroadcast"), "broadcast")
        plan = only((x for x in same if x["kind"] == "PlanningMemory"), "plan")
        call = only((x for x in same if x["kind"] == "ModelCallTrace"
                     and x["details"]["task_role"] == "executive_planner"), "planning attempt")
        receipt = only((x for x in t["billing"]["attempts"] if x["attempt_id"] == call["attempt_id"]
                        and audit.wave_request(x) == audit.wave_request(e)), "receipt")
        require(e["wave_id"] and plan["logical_id"] == call["logical_id"] == receipt["logical_id"]
                and call["logical_id"] and call["details"]["ok"] and receipt["ok"], "wrong planning attempt")
        require(origin["at_ms"] <= plan["at_ms"] <= call["started_ms"] <= call["at_ms"]
                <= broadcast["at_ms"] <= e["at_ms"], "causal order")
        require(call["duration_ms"] == receipt["latency_ms"] and call["started_ms"] == receipt["started_at_ms"]
                and len(broadcast["details"]["action_ids"]) == d["action_count"], "wrong action count or timing")
        usage = receipt["usage_details"]
        row.update(broadcast_ms=broadcast["at_ms"] - started, duration_ms=call["duration_ms"],
                   input=usage["input"], output=usage["output"], cached_input=usage.get("cached_input"))
        if external and d["disposition"] == "recorded":
            initial = retained(e)
            observation = only((a for a in captures if a["fields"] == ["actions"] and a["finish"] == "stop"
                                and a["input"] == usage["input"] and a["output"] == usage["output"]
                                and json.loads(a["answer"]).get("thought", {}).get("note") == initial["note"]),
                               "observation reply")
            originals[e["wave_id"]] = observation["sha256"]
        if d["source"] != "concern" or d["disposition"] not in ("declined", "adopted", "merged"):
            continue
        offer = only((x for x in decisions if by_trigger(x) == trigger
                      and x["details"]["disposition"] == "offered"), "concern offer")
        require(all(d[k] == offer["details"][k] for k in ("source", "concern_id", "concern_revision"))
                and offer["at_ms"] <= plan["at_ms"] and not d["action_count"], "wrong offer")
        prior = only((x for x in decisions if x["details"]["disposition"] == "recorded"
                      and x["details"]["concern_id"] == d["concern_id"]
                      and x["details"]["concern_revision"] == d["concern_revision"]), "initial observation")
        require(prior["at_ms"] <= offer["at_ms"], "observation after offer")

        initial, later = retained(prior), retained(e)
        require(initial["topic"] == later["topic"], "topic mismatch")
        # Join host records by identity. The proxy does not receive a host wave ID,
        # so demand a unique independent match on the emitted text AND usage.
        answer = only((a for a in captures if a["fields"] == REVIEW and a["input"] == usage["input"]
                       and a["output"] == usage["output"] and evolution.cause(a) in {"positive", "negative"}
                       and " ".join(json.loads(a["answer"])["reason"].split()) == later["note"]), "review reply")
        require(answer["sha256"] not in seen, "review reply reused")
        seen.add(answer["sha256"])
        choice = json.loads(answer["answer"])
        require((d["disposition"] != "declined") == choice["adopt"] == d["proposed"], "choice mismatch")
        if choice["adopt"]:
            goal = only((g for g in t["state"]["mind"]["temporal_goals"]
                         if g["progress"]["id"] == d["goal_id"]
                         and g["progress"]["revision"] == d["goal_revision"]), "adopted or existing goal")
            purpose = goal["progress"]["purpose"]
            require(goal["progress"]["arena"] == e["arena_key"], "wrong goal scope")
            if d["disposition"] == "adopted":
                require(purpose["adopted_wave"] == e["wave_id"] and purpose["concern"] == d["concern_id"]
                        and goal["description"] == " ".join(choice["purpose"].split())
                        and purpose["until"] == " ".join(choice["stop_when"].split()), "unrelated goal")
            else:
                require(purpose["adopted_wave"] != e["wave_id"] and
                        (goal["description"] == " ".join(choice["purpose"].split())
                         or purpose["topic"] == later["topic"]), "unrelated merge")
        else:
            require(d["goal_id"] is None and d["goal_revision"] is None, "declined review created a goal")
        concern = only((c for c in agency["concerns"] if c["id"] == d["concern_id"]), "concern")
        # Two different encounters may revise one topic. Internal reviews may
        # settle the latest revision but must not mint another external sample.
        revisions = [x["details"]["concern_revision"] for x in decisions
                     if x["details"]["source"] == "observation" and x["details"]["concern_id"] == concern["id"]]
        require(revisions == list(range(1, len(revisions) + 1))
                and concern["reviewed"] == d["concern_revision"] == concern["revision"]
                and concern["samples"] == len(revisions) == concern["revision"], "wrong settlement")
        row.update(request=answer["sha256"], observation=originals[prior["wave_id"]],
                   prior_retained=True, samples=concern["samples"],
                   current_note_matches_observation=concern["note"] == initial["note"],
                   current_note_matches_review=concern["note"] == later["note"])
    require(len(seen) == sum(a["fields"] == REVIEW for a in captures), "unmatched review, check raw trace")
    return output


def verify(path):
    trial = json.loads((path / "trial.json").read_bytes())
    answers = json.loads((path / "answers.json").read_bytes())
    require([x["content"] for x in trial["inputs"]] == evolution.CASES[path.name][1], "changed stimuli")
    report = audit.trial(path.parent, path.name)
    require(not (report["unlinked_plans"] or report["running"] or report["failed"] or report["llm_unreported"])
            and audit.no_reminder(trial), "incomplete or timed")
    report.update(answers_sha256=local.sha(path / "answers.json"), diagnostics=evolution.diagnose(trial, answers),
                  decisions=decision_rows(trial, answers))
    replies = {a["sha256"]: json.loads(a["answer"]) for a in answers
               if a["fields"] in (["actions"], REVIEW)}
    earlier = []
    for row in report["decisions"]:
        if digest := row.get("request"):
            raw = path / (digest + ".json")
            require(local.sha(raw) == digest, "changed request")
            tail = json.loads(raw.read_bytes())["messages"][-1]["content"]
            inner = tail.split("<inner-context>\n", 1)[-1].split("</inner-context>", 1)[0]
            lines = [json.loads(line) for line in inner.splitlines()]
            note = replies[row["observation"]]["thought"]["note"]
            require(any(note in line for line in lines), "review missing its original note")
            row.update(earlier_reviews=len(earlier),
                       earlier_notes_visible=sum(any(n in s for s in lines) for n, _ in earlier),
                       earlier_reasons_visible=sum(any(r in s for s in lines) for _, r in earlier))
            earlier.append((note, replies[digest]["reason"]))
    return report


def recheck(path):
    """Recompute from original traces. Never replace the original audit or failed observations."""
    manifest = json.loads((path / "manifest.json").read_bytes())
    require(list(manifest["results"]) == list(CASES), "incomplete study")
    return dict(manifest=local.sha(path / "manifest.json"), script=local.sha(Path(__file__)),
                results={name: verify(path / name) for name in CASES})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("out", "server", "model", "binary"):
        parser.add_argument("--" + key, type=lambda s: Path(s).resolve(), required=True)
    parser.add_argument("--device", default="Vulkan1")
    a = parser.parse_args()
    a.out.mkdir(parents=True)
    manifest = dict(binary=local.sha(a.binary), script=local.sha(Path(__file__)), model=local.MODEL,
                    server=local.sha(a.server), device=a.device, seconds=SECONDS, spacing=evolution.SPACING,
                    idle=agency_window.IDLE_MS, cases=CASES, results={},
                    sources={m.__name__: local.sha(Path(m.__file__)) for m in
                             (local, evolution, discrepancy, audit, agency_window)})
    local.dump(a.out / "manifest.json", manifest)
    with local.llama(a) as service:
        for name in CASES:
            bio, articles = evolution.CASES[name]
            path = a.out / name
            with observer(service) as proxy:
                row = local.run(a.binary, (proxy.server_port, proxy.key), path, name, agency_window.IDLE_MS,
                                SECONDS, partial(discrepancy.prepare, identity=bio), articles,
                                sample_agency=True, spacing=evolution.SPACING)
            local.dump(path / "answers.json", proxy.observed)
            for digest, raw in proxy.requests.items():
                (path / (digest + ".json")).write_bytes(raw)
            try:
                row["audit"] = verify(path)
            except (ValueError, KeyError, TypeError) as exc:
                row.update(complete=False, failure=str(exc))
            manifest["results"][name] = row
            local.dump(a.out / "manifest.json", manifest)
    require(all(r["complete"] for r in manifest["results"].values()), "incomplete observation, see manifest")


if __name__ == "__main__":
    main()
