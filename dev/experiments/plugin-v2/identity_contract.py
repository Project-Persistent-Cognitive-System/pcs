"""Offline reference for provenance and revocable identity evidence, without a model."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from hashlib import sha256
import json


def _digest(*parts: str) -> str:
    # Match the host's length-prefixed byte strings, including non-ASCII data.
    h = sha256()
    for part in parts:
        raw = part.encode("utf-8")
        h.update(len(raw).to_bytes(8, "big"))
        h.update(raw)
    return h.hexdigest()


def arena(plugin: str, instance: str, account: str, kind: str, peer: str) -> str:
    return "remote." + _digest(plugin, instance, account, kind, peer)


def anchor(arena_key: str, sender: str) -> str:
    return "remote:" + _digest(arena_key, sender)


@dataclass(frozen=True, order=True)
class Speaker:
    scope: str
    anchor: str


def hard_index(entities):
    """Read the same two spellings as memory::anchor_index. Ambiguity is not a match."""
    result = {}
    for entity in entities:
        owner = entity["seed_id"]
        if owner.startswith("obs:"):
            continue
        for medium, value in entity["hard_anchors"].items():
            for spelling in (value, f"{medium}:{value}"):
                if result.setdefault(spelling, owner) != owner:
                    result[spelling] = None
    return result


@dataclass(frozen=True, eq=False)
class Connection:
    plugin: str
    instance: str
    account: str


@dataclass(frozen=True, eq=False)
class Route:
    """Only the host holds these references. A new attachment fences old callbacks."""
    scope: str
    peer: str
    kind: str
    stream: str
    producer: str


@dataclass(frozen=True)
class Observation:
    root: str
    revision: int
    speaker: Speaker
    producer: str
    stream: str
    event: str
    state: str
    text: str
    source_ms: int | None
    quote: tuple[str, int] | None


@dataclass(frozen=True)
class Judgment:
    status: str
    support: int = 0
    against: int = 0


class Trial:
    """In-memory experiment. Routes, visibility and manual edits are host inputs.

    Only receive() consumes untrusted observations. No operation produces a grant,
    updates a PCS entity, or changes the visibility of a stored episode.
    """

    def __init__(self, seeds=(), *, replay=()):
        self._index = hard_index(seeds)
        self._routes = {}  # live input reference -> connection
        self._active = {}
        self._calls = set()
        self._history = {}
        self._latest = {}
        self._evidence = {}
        self._edits = {}
        # Trusted experiment journal only. Restoring an observation never
        # reauthorizes a connection, a media stream or a manual decision.
        for line in replay:
            raw = json.loads(line)
            raw["speaker"] = Speaker(**raw["speaker"])
            if raw["quote"] is not None:
                raw["quote"] = tuple(raw["quote"])
                if raw["quote"] not in self._history:
                    raise ValueError("missing source")
            item = Observation(**raw)
            if item.root != _digest(item.speaker.scope, item.producer, item.stream, item.event):
                raise ValueError("invalid provenance")
            self._record(item)
            if item.stream:
                self._calls.add(item.stream)

    def journal(self):
        """Serialize synthetic observation history, never active routes or permissions."""
        for item in self._history.values():
            yield json.dumps(asdict(item), ensure_ascii=False) + "\n"

    def attach(self, plugin, instance, account, allowed):
        """Replace a verified connection's receive grants, including on account switch."""
        if not all((plugin, instance, account)):
            raise ValueError("unbound endpoint")
        owner = plugin, instance
        for route in list(self._routes):
            if self._routes[route] is self._active.get(owner):
                del self._routes[route]
        connection = self._active[owner] = Connection(plugin, instance, account)
        issued = {}
        for peer, kind in allowed.items():
            if kind not in {"direct", "group"} or not peer:
                raise ValueError("invalid conversation")
            scope = arena(plugin, instance, account, kind, peer)
            issued[peer] = Route(scope, peer, kind, "", plugin)
        self._routes.update(dict.fromkeys(issued.values(), connection))
        return connection, issued

    def connected(self, connection, peer, producer, session):
        """Host fixture for a verified, connected direct call. No IM grant is required."""
        owner = connection.plugin, connection.instance
        if (self._active.get(owner) is not connection or not all((peer, producer, session))
                or session in self._calls):
            raise PermissionError("unbound or repeated call")
        self._calls.add(session)
        route = Route(arena(*owner, connection.account, "direct", peer), peer, "call", session, producer)
        self._routes[route] = connection
        return route

    def hangup(self, route):
        if route.kind == "call":
            self._routes.pop(route, None)

    def receive(self, route, event, text, *, sender=None, revision=1, state="final",
                source_ms=None, quote=None):
        if route not in self._routes:
            raise PermissionError("expired generation")
        if route.kind != "group":
            if sender is not None and sender != route.peer:
                raise ValueError("conflicting sender")
            sender = route.peer
        if not all(isinstance(x, str) and x.strip() and len(x.encode()) <= 128
                   for x in (sender, event)):
            raise ValueError("invalid reference")
        if (type(revision) is not int or revision < 1 or state not in {"partial", "final", "withdrawn"}
                or not isinstance(text, str) or len(text.encode()) > 16384
                or (state == "withdrawn" and text) or (state != "withdrawn" and not text.strip())
                or source_ms is not None and (type(source_ms) is not int or source_ms < 0)):
            raise ValueError("invalid event")
        if quote is not None:
            # No existence oracle for another arena. Quotes never supply authorship.
            if not self._current(quote) or quote.speaker.scope != route.scope:
                raise ValueError("unavailable reference")
        author = Speaker(route.scope, anchor(route.scope, sender))
        root = _digest(route.scope, route.producer, route.stream, event)
        return self._record(Observation(root, revision, author, route.producer, route.stream, event,
                                        state, text, source_ms,
                                        (quote.root, quote.revision) if quote else None))

    def _record(self, item):
        old = self._latest.get(item.root)
        if old:
            if old == item:
                return old
            if (old.speaker != item.speaker or old.state == "withdrawn" or item.revision <= old.revision
                    or (item.state != "withdrawn" and old.quote != item.quote)
                    or (old.state == "final" and item.state == "partial")):
                raise ValueError("conflicting or stale revision")
        self._history[item.root, item.revision] = item
        self._latest[item.root] = item
        return item

    def _current(self, item):
        return (isinstance(item, Observation) and item.state == "final"
                and self._latest.get(item.root) is item)

    def _visible(self, visible):
        return [item for item in self._latest.values()
                if item.speaker.scope in visible and item.state == "final"]

    @staticmethod
    def _pair(a, b):
        if a == b:
            raise ValueError("same anchor")
        return tuple(sorted((a, b)))

    def hypothesize(self, left, right, *, supports, visible):
        """An existing deliberation can cite two observed roots, never resolve them."""
        if type(supports) is not bool:
            raise ValueError("expected a polarity")
        for item in (left, right):
            if (not self._current(item) or item.speaker.scope not in visible
                    or item.quote is not None):
                raise ValueError("not independent current evidence")
        pair = self._pair(left.speaker, right.speaker)
        refs = tuple(sorted((left, right), key=lambda x: x.speaker))
        # One report per pair of revisions, including when recalled in reverse order.
        key = tuple((x.root, x.revision) for x in refs)
        self._evidence.setdefault(pair, {})[key] = supports

    def edit(self, a, b, decision):
        """Operator-only simulation of a reversible pair decision, not a profile write."""
        pair = self._pair(a, b)
        if decision not in {"confirmed", "distinct", "revoke"}:
            raise ValueError("invalid decision")
        if decision == "confirmed" and (
                any(self._index.get(p.anchor, True) is None for p in pair)
                or len({self._index[p.anchor] for p in pair if p.anchor in self._index}) > 1):
            raise ValueError("edit registered anchors at their source")
        self._edits.setdefault(pair, []).append(decision)

    def judge(self, a, b, visible):
        # Caller supplies the already authorized native scopes, not released copies.
        if not {a.scope, b.scope} <= set(visible):
            return Judgment("unknown")
        if a == b:
            return Judgment("same-anchor")
        pair = self._pair(a, b)
        edits = self._edits.get(pair)
        if edits and edits[-1] != "revoke":
            return Judgment(edits[-1])
        if any(p.anchor in self._index and self._index[p.anchor] is None for p in pair):
            return Judgment("ambiguous")
        if self._index.get(a.anchor) and self._index[a.anchor] == self._index.get(b.anchor):
            return Judgment("registered")
        # Conservative disjoint witness counts per polarity. Stable ordering
        # makes replay independent of the order a reviewer saw the reports.
        used = {True: set(), False: set()}
        for key, sign in sorted(self._evidence.get(pair, {}).items()):
            roots = {root for root, _ in key}
            if used[sign].isdisjoint(roots) and all(self._current(self._history[ref]) for ref in key):
                used[sign].update(roots)
        yes, no = (len(used[sign]) // 2 for sign in (True, False))
        status = ("disputed" if yes and no else "possible" if yes
                  else "counterevidence" if no else "unknown")
        return Judgment(status, yes, no)

    def recall(self, person, visible):
        """Strict, one-hop attribution over an already visible set. No graph expansion."""
        return [item for item in self._visible(visible)
                if self.judge(person, item.speaker, visible).status
                in {"same-anchor", "registered", "confirmed"}]
