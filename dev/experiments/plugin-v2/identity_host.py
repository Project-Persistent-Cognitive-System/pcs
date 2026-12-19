"""Check the identity reference against an isolated, offline host and real Node IPC.

Run with Python 3.11+, Node 26 and a built host, from the repository root:
    python -B dev/experiments/plugin-v2/identity_host.py --binary dev/target/debug/pcs-app.exe
"""

import argparse
from collections import Counter
from contextlib import closing
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import sqlite3
import sys
import tempfile
import time
from uuid import UUID

from identity_contract import _digest, anchor, arena

DEV = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(DEV / "plugin-kit"))
from smoke import Instance, LOOPBACK, check, eventually


PLUGINS = (("fixture-east", "east"), ("fixture-west", "west"))
FIRST, SECOND = "sample-甲", "sample-乙"
KNOWN = "ent_fixture_contact"
BOUND = "ent_fixture_runtime"
PEERS = {"known": "direct", "guest": "direct", "room": "group"}

# The synthetic interaction port is a local test button. Four presses dispatch
# before/stable/new-ID/after probes, the fifth switches the synthetic profile.
# No timers, platform SDKs, account storage or native filesystem grants.
ENDPOINT = r"""
import { serve } from "@pcs/plugin-sdk";
const peers = ["known", "guest", "room"].map(id =>
  ({id,kind:id === "room" ? "group" : "direct",label:"Twin"}));
let account = "sample-甲", presses = 0;
function profile(ctx) {
  ctx.ports.send("endpoint.v1",{op:"profile",state:"online",account,peers});
}
function burst(ctx, phase, source) {
  function send(peer, sender, serial, text, extra={}) {
    ctx.ports.send("endpoint.v1",{op:"message",peer,sender,
      event:phase + "-" + serial,text,...extra});
  }
  for (const {id} of peers) {
    const direct = id !== "room";
    const text = phase + " " + plugin + " " + account + " " + id;
    // The fixed id replays after restart. A new id with identical text must
    // still reach memory; the conflicting resend never may.
    const sources = burstMode && phase === "authorized" ? ["fixed", ctx.generation] : [source];
    for (const origin of sources) {
      send(id, direct ? "forged" : "known", origin + "-1", text + " one?",
           direct ? {quote:null, forward:false} : {quote:{sender:"control:principal"}});
      send(id, "other", origin + "-1", "duplicate must be rejected?");
      if (!direct) send(id, "guest", origin + "-2", text + " two?", {forward:true});
    }
  }
}
await serve({
  sense:profile,
  port(ctx,{channel,json:q}) {
    if (channel === "interaction.v1" && q.op === "login") {
      if (presses === 4) {
        account = "sample-乙";
        presses = 0;
        profile(ctx);
      } else {
        burst(ctx, ["before","authorized","authorized","after"][presses],
              presses === 2 ? ctx.generation : "fixed");
        presses++;
      }
      return {json:{state:"online"}};
    }
    if (q.op === "send") {
      if (!peers.some(p => p.id === q.peer) || !q.text) throw Error("bad delivery");
      return {json:{state:"delivered"}};
    }
  }
});
"""


def install(app, burst):
    anchors = {}
    packages = {}
    for plugin, name in PLUGINS:
        anchors[name] = anchor(arena(plugin, name, FIRST, "direct", "known"), "known")
        path = app.root / (name + ".json")
        entry = path.with_suffix(".mjs")
        bundle = path.with_suffix(".pcsp")
        path.write_text(json.dumps({
            "id": plugin, "version": "1.0.0", "runtime": "node", "api": 2,
            "actions": [], "observe": True, "state_schema": None,
            "features": ["interaction.v1", "endpoint.v1"],
        }), encoding="utf-8")
        entry.write_text(f"const plugin = {json.dumps(plugin)}, burstMode = {json.dumps(burst)};\n"
                         + ENDPOINT, encoding="utf-8")
        digest = app.cli("pack", path, entry, bundle, "--sdk")["sha256"]
        app.cli("install", bundle, "--sha256", digest)
        app.cli("enable", name, "--sha256", digest, "--trust-code", "--arena", "private",
                "--feature", "interaction.v1", "--feature", "endpoint.v1", "--observe")
        packages[name] = digest
    seeds = app.config / "personas/default_seeds.toml"
    with seeds.open("a", encoding="utf-8") as output:
        output.write(f"""
[[seed_entities]]
seed_id = "{KNOWN}"
canonical_name = "Twin"
aliases = []
hard_anchors = {{ east = "{anchors['east']}", west = "{anchors['west']}" }}
trust = 0.8
warmth = 0.7
baseline_style = ""
public_impression = ""
""")
    return packages, anchors


def status(app, name, account):
    def probe():
        state = app.settings("GET", f"/{name}/status")
        if state["state"] == "online" and state["account"] == account:
            return state
    return eventually("synthetic profile " + name, probe)


def press(app, name, state):
    reply = app.settings("POST", f"/{name}/interactions",
                         {"generation": state["generation"], "kind": "login"})
    check(reply["state"] == "online", "fixture did not acknowledge probe")


def access(app, name, state, enabled):
    body = {"generation": state["generation"], "revision": state["revision"], "voice": None,
            "peers": [dict(id=p, receive=enabled, reply=enabled, dial=False, answer=False)
                      for p in PEERS]}
    result = app.settings("PUT", f"/{name}/access", body)
    check(all(p["receive"] == p["reply"] == enabled and not (p["answer"] or p["dial"])
              for p in result["peers"]), "unexpected access grant")
    app.settings("PUT", f"/{name}/access", body, status=409)
    return result


def event_id(key, event):
    raw = bytearray.fromhex(_digest("event.v1", key, "message", event)[:32])
    raw[6] = (raw[6] & 15) | 0x80
    raw[8] = (raw[8] & 63) | 0x80
    return str(UUID(bytes=bytes(raw)))


def expected(plugin, name, account, generation, repeat):
    result = {}
    for peer, kind in PEERS.items():
        key = arena(plugin, name, account, kind, peer)
        senders = [peer] if kind == "direct" else ["known", "guest"]
        source = "fixed" if repeat == 1 else generation
        result[key] = [(anchor(key, who), f"authorized {plugin} {account} {peer} {suffix}?",
                        event_id(key, f"authorized-{source}-{i}"), "Relay" if kind == "group" else "Direct")
                       for i, (who, suffix) in enumerate(zip(senders, ("one", "two")), 1)]
    return result


def database(app):
    # The offline embedding space may use the configured database directly.
    files = [p for p in (app.root / "data").glob("pcs_memory.sqlite3*")
             if p.name == "pcs_memory.sqlite3"
             or p.name.removeprefix("pcs_memory.sqlite3.offline-").isdigit()]
    check(len(files) == 1, "expected one offline memory database")
    return sqlite3.connect(files[0].as_uri() + "?mode=ro", uri=True)


def bind_guests(app, observed, *, remove_west=False):
    """Replace the guest profile. Omitting a previously bound anchor detaches it."""
    bindings = {}

    def update(entity, expected_status, authorize=True, observed_key=None):
        keys = {"observed": observed_key} if observed_key else bindings
        profile = {"canonical_name": observed_key or "Twin", "hard_anchors": keys, "aliases": [],
                   "baseline_style": "", "public_profile": "", "scoped_facets": []}
        headers = {"Content-Type": "application/json"}
        if authorize:
            headers["Authorization"] = "Bearer " + app.token
        with closing(HTTPConnection(LOOPBACK, app.port, timeout=5)) as conn:
            conn.request("PUT", "/api/v1/memory/entities/" + entity, json.dumps(profile), headers)
            response = conn.getresponse()
            check(response.status == expected_status, f"unexpected profile status {response.status}")
            if response.status == 200:
                result = json.loads(response.read())
                check(result["entity_id"] == entity and result["hard_anchors"] == keys,
                      "runtime profile did not preserve both anchors")

    update(BOUND, 401, authorize=False)
    for plugin, name in PLUGINS:
        if remove_west and name == "west":
            continue
        bindings[name] = anchor(arena(plugin, name, FIRST, "direct", "guest"), "guest")
        update(BOUND, 200)
    update("ent_fixture_conflict", 409)
    key = bindings["east"]
    update("obs:invented", 422, observed_key=key)
    update(observed[key], 422, observed_key="other")
    update(observed[key], 200, observed_key=key)
    return bindings


def episodes(db):
    rows = db.execute("""
        SELECT ep.episode_id, ep.arena_key, ep.content, ep.integrity_level,
               ep.confidentiality_json, ep.source_type, edge.entity_id
        FROM episodes ep LEFT JOIN episode_entity_edges edge USING (episode_id)
        WHERE ep.arena_key LIKE 'remote.%'
    """)
    result = {}
    for eid, key, content, integrity, scope, source, entity in rows:
        check(integrity == 0 and json.loads(scope) == {"ArenaScoped": key},
              "episode gained authority or lost its arena")
        check(source == "direct_observed", "unexpected episode source")
        result.setdefault(eid, (key, content, set()))[2].add(entity)
    return result


def recall(app, db, messages, as_agent):
    """Use the same lookup in each active arena. Require a positive local control."""
    stored = episodes(db)
    query = next(iter(messages.values()))[0][1]
    headers = {"Authorization": "Bearer " + app.token, "Content-Type": "application/json"}
    for key in messages:
        with closing(HTTPConnection(LOOPBACK, app.port, timeout=10)) as conn:
            conn.request("POST", "/api/v1/memory/recall",
                         json.dumps({"arena_key": key, "query": query, "limit": 100,
                                     "as_agent": as_agent, "viewer_integrity": "UntrustedExternal"}), headers)
            response = conn.getresponse()
            check(response.status == 200, f"recall status {response.status}")
            hits = json.loads(response.read())["hits"]
        found = {item["episode_id"] for item in hits if item["episode_id"] in stored}
        local = {eid for eid, (scope, _, _) in stored.items() if scope == key}
        check(found and found <= local, "missing positive control or cross-scope episode")
        for item in hits:
            if item["episode_id"] in found:
                _, text, participants = stored[item["episode_id"]]
                check(text == item["content"] and participants == set(item["entity_ids"]),
                      "recall changed the author or the content")


def exercise(app, db, plugin, name, account, repeat, burst=False):
    state = status(app, name, account)
    check({p["id"]: p["kind"] for p in state["peers"]} == PEERS
          and all(p["label"] == "Twin" and not (p["receive"] or p["reply"])
                  for p in state["peers"]), "expected disabled, same-name peers")
    press(app, name, state)
    enabled = access(app, name, state, True)
    messages = expected(plugin, name, account, state["generation"], repeat)
    if burst:
        for key, extra in expected(plugin, name, account, state["generation"], 2).items():
            messages[key].extend(extra)

    def ready():
        actions = app.state()["action_space"]
        if all(any(a["action_id"] == "speak" for a in actions.get(key, [])) for key in messages):
            return True

    eventually("authorized speech catalog", ready)
    press(app, name, enabled)
    if repeat > 1:
        press(app, name, enabled)

    def retained():
        stored = list(episodes(db).values())
        if all(sum(body.count(text) for k, body, _ in stored if k == key) >= repeat + int(burst)
               for key, entries in messages.items() for _, text, _, _ in entries):
            return True

    if burst:
        # Every accepted ID is checked after shutdown. A reply is a separate
        # measurement. Keep the normal test's 20-second observation ceiling.
        deadline = time.monotonic() + 20
        while not retained() and time.monotonic() < deadline:
            time.sleep(0.1)
    else:
        eventually("verified response and durable speaker edges for " + name, retained, timeout=20)
        for as_agent in (False, True):
            recall(app, db, messages, as_agent)
    revoked = access(app, name, enabled, False)
    if repeat == 1:
        press(app, name, revoked)
    press(app, name, revoked)
    eventually("revoked catalog", lambda: True if messages.keys().isdisjoint(
        app.state()["action_space"]) else None)
    return messages


def archived(author, text, kind):
    prefix = "[转述或引用] " if kind == "Relay" else ""
    return f"[user:{author}] {prefix}{text}"


def verify(db, windows, anchors, *, before=None, bindings=None, burst=False):
    before = before or {}
    bindings = bindings or {}
    observed = {}
    profiles = {}
    for entity, canonical, raw in db.execute(
            "SELECT entity_id, canonical_name, hard_anchors_json FROM entities"):
        keys = json.loads(raw)
        if entity in (KNOWN, BOUND):
            profiles[entity] = keys
        elif entity.startswith("obs:"):
            check(keys == {"observed": canonical} and canonical not in observed,
                  "non-unique observed identity")
            observed[canonical] = entity
    check(profiles == ({KNOWN: anchors, BOUND: bindings} if bindings else {KNOWN: anchors}),
          "hard anchors changed")
    expected_anchors = {a for items in windows.values() for a, _, _, _ in items}
    check(set(observed) == expected_anchors - set(anchors.values()), "wrong observed identities")
    identities = observed | {a: KNOWN for a in anchors.values()}
    actual = {}
    for key, seq, raw in db.execute(
            "SELECT arena_key, arena_seq, frozen_turns_json FROM arena_checkpoints"):
        users = [t for t in json.loads(raw) if t["role"] == "User"]
        if not users:
            continue
        check(seq == len(users) and [t["arena_seq"] for t in users] == list(range(1, seq + 1)),
              "wrong ingress watermark")
        check(all(t["label"] == {"integrity": "UntrustedExternal",
                                 "confidentiality": {"ArenaScoped": key}} for t in users),
              "known contact elevated or outside its arena")
        actual[key] = [(t["sender_anchor"], t["content"], t["observation"],
                        t.get("observation_kind", "Direct")) for t in users]
    check(actual == windows, "wrong source, duplicate, unauthorized or missing input")
    stored = episodes(db)
    check(all(stored.get(eid) == row for eid, row in before.items()),
          "runtime binding rewrote historical episodes or their participant edges")
    after = identities | {a: BOUND for a in bindings.values()}
    retained = {key: [] for key in windows}
    for eid, (key, body, entities) in stored.items():
        lines = [s for s in body.splitlines() if s.startswith("[user:")]
        check(lines and "[assistant] " in body, "missing user or acknowledged delivery")
        if eid not in before:  # Previous stages already checked the exact edges above.
            matching = {archived(a, text, kind): after[a] for a, text, _, kind in windows[key]}
            check(entities == {matching[line] for line in lines}, "speaker edges differ from senders")
        retained[key].extend(lines)
    for index, (key, inputs) in enumerate(windows.items()):
        target = Counter(archived(a, text, kind) for a, text, _, kind in inputs)
        actual = Counter(retained[key])
        if burst:
            print(f"arena {index}: accepted={len(inputs)} archived_lines={actual.total()} "
                  f"missing_lines={(target - actual).total()} excess_lines={(actual - target).total()}")
        else:
            check(actual == target, "expected each accepted input in exactly one observed episode")
    print(f"PASS {len(windows)} arenas, {sum(map(len, windows.values()))} user turns, "
          f"{len(observed)} observed identities, 2 private anchors -> 1 seed, "
          f"{len(stored)} episodes, {sum(len(row[2]) for row in stored.values())} speaker edges")
    return observed


def verify_sources(app, windows, burst=False):
    """Compare the real bounded journal with accepted windows, including UUID version."""
    files = list((app.root / "data").glob("*.plugins.sqlite3"))
    check(len(files) == 1, "missing plugin sidecar")
    saved = []
    with closing(sqlite3.connect(files[0].as_uri() + "?mode=ro", uri=True)) as db:
        for name, raw in db.execute("SELECT plugin_id,payload FROM snapshots"):
            check(name.startswith("ext.inbox") and len(name.split(".")) == 3,
                  "journal shares a plugin-controlled namespace")
            bucket = json.loads(raw)
            check(0 < len(bucket) <= 256 and all(UUID(i).version == 8 for i in bucket),
                  "unexpected data in event journal")
            saved.extend(bucket)
    accepted = [i for entries in windows.values() for _, _, i, _ in entries]
    check(len(accepted) == len(set(accepted)) == (24 if burst else 28) and sorted(saved) == sorted(accepted),
          "delivered observation IDs differ from durable journal")
    if burst:
        print("PASS ingress only: 24 unique event IDs in both windows and durable journal")
    else:
        print("PASS durable replay: 28 fixed deliveries -> 12 events, 16 same-text new events preserved")


def burst_history(app, windows):
    """Diagnose stages by scope and trigger, never by matching adjacent timestamps."""
    headers = {"Authorization": "Bearer " + app.token, "Content-Type": "application/json"}
    for index, key in enumerate(windows):
        with closing(HTTPConnection(LOOPBACK, app.port, timeout=10)) as conn:
            conn.request("POST", "/api/v1/telemetry/query",
                         json.dumps({"arena_key": key, "limit": 250}), headers)
            response = conn.getresponse()
            check(response.status == 200, "telemetry unavailable")
            page = json.loads(response.read())
        check(not page["next_cursor"] and not page["gaps"], "incomplete burst history")
        events = page["events"]
        arrivals = [e["trigger_seq"] for e in events if e["kind"] == "PerceptStamped"]
        check(sorted(arrivals) == list(range(1, len(windows[key]) + 1)), "missing ingress stamps")
        attention = [(e["trigger_seq"], e["details"]["passed"]) for e in events
                     if e["kind"] == "AttentionAssessed"]
        waves = [(e["trigger_seq"], len(e["details"]["action_ids"])) for e in events
                 if e["kind"] == "ConsciousWaveBroadcast"]
        delivered = [e["trigger_seq"] for e in events if e["kind"] == "SpeechSegmentDelivered"]
        print(f"arena {index}: attention(seq,pass)={attention} waves(seq,actions)={waves} "
              f"delivered(seq)={delivered}")


def run(app, binary, burst):
    packages, anchors = install(app, burst)
    windows = {}
    with app.running(binary):
        app.expect(packages)
        with closing(database(app)) as db:
            for plugin, name in PLUGINS:
                windows.update(exercise(app, db, plugin, name, FIRST, 1, burst))
            plugin, name = PLUGINS[0]
            press(app, name, status(app, name, FIRST))
            windows.update(exercise(app, db, plugin, name, SECOND, 1, burst))
            if burst:
                burst_history(app, windows)
    with closing(database(app)) as db:
        observed = verify(db, windows, anchors, burst=burst)
        if burst:
            verify_sources(app, windows, burst=True)
            return
        original = episodes(db)
    # SAME seed_id with a different anchor. A silent overwrite would change both
    # persisted identity and future attribution on the second launch.
    seeds = app.config / "personas/default_seeds.toml"
    source = seeds.read_text(encoding="utf-8")
    check(source.count(anchors["east"]) == 1, "missing synthetic seed anchor")
    seeds.write_text(source.replace(anchors["east"], "unused:changed"), encoding="utf-8")
    # Only genuinely new source IDs should extend the windows on restart.
    for repeat in (2, 3):
        with app.running(binary):
            app.expect(packages)
            if repeat == 3:
                with closing(database(app)) as db:
                    row = db.execute("SELECT hard_anchors_json FROM entities WHERE entity_id=?",
                                     (BOUND,)).fetchone()
                    check(row and json.loads(row[0]) == bindings, "binding missing before detach")
            bindings = bind_guests(app, observed, remove_west=repeat == 3)
            with closing(database(app)) as db:
                for plugin, name in PLUGINS:
                    for key, items in exercise(app, db, plugin, name, FIRST, repeat).items():
                        windows[key].extend(items)
        with closing(database(app)) as db:
            final = verify(db, windows, anchors, before=original, bindings=bindings)
            check(final == observed, "observed identity changed across restart")
            original = episodes(db)
    print("PASS unchanged seed on reimport, live profile bind and detach, 401/409/422, "
          "west guest returns to original identity, old episodes and edges unchanged")
    verify_sources(app, windows)
    print("PASS strict and external-viewer recall, relay attribution, grants, revocation, account switch, "
          "and identity reuse after restart with event replay")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--burst", action="store_true", help="24-event intake and per-arena response diagnostic")
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    # Only the credential-free repository templates, never a custom runtime.
    os.environ["PCS_TEST_TEMPLATES"] = str(DEV / "config")
    with tempfile.TemporaryDirectory(prefix="PCS identity ") as tmp:
        run(Instance(Path(tmp)), binary, args.burst)
