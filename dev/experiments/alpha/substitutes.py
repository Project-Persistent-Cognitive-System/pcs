"""Counterfactual policy comparison. Synthetic legal methods, no model calls."""
import argparse
from collections import defaultdict, deque
from hashlib import sha256
import json
from math import exp2, floor
from pathlib import Path
from statistics import fmean

WINDOW, HALF, COUNT, HISTORY, STEPS = 3600, 600, 8, 128, 192
POLICIES = ("cold", "greedy", "round", "stable", "recent", "innovation", "positive")


def draw(key, n, k):
    digest = sha256(f"{key}/{n}/{k}".encode()).digest()
    return int.from_bytes(digest[:8], "big") / (2**64)


def streams(holdout):
    spans = () if holdout else (48, 1, *range(2, 33))
    for span in spans:
        for phase in (0, 1):
            for dt in (1, 60, 600):
                label = ("reversal" if span == 48 else
                         "alternating" if span == 1 else "intermediate")
                yield label, f"{span}-{phase}-{dt}", dt, [
                    tuple(int((n // span + phase) % 2 == k) for k in range(2))
                    for n in range(STEPS)]
    seeds = range(100, 124) if holdout else range(12)
    for seed in seeds:
        for m in ((2, 3, 6) if holdout else (2, 4, 8)):
            dt = (2, 15, 180, 480)[seed % 4] if holdout else (1, 60, 600)[seed % 3]
            key = f"{seed}-{m}"
            # All methods have a stationary return probability. The best is
            # not always the first and is not revealed to the policy.
            yield "stationary", key, dt, [
                tuple(int(draw(key, n, k) < 0.1 + 0.8 * ((seed+k) % m) / (m-1))
                      for k in range(m)) for n in range(STEPS)]
            for keep in (0.1, 0.5, 0.9):
                valid = seed % m
                rows = []
                for n in range(STEPS):
                    if draw(key, n, "flip") >= keep:
                        valid = (valid + 1 + int(draw(key, n, "alt") * (m-1))) % m
                    rows.append(tuple(int(valid == k) for k in range(m)))
                yield f"retain-{keep}", key, dt, rows


def predict(h, now):
    signed, mass = 0., 2.
    for t, result in reversed(h):
        if 0 <= now - t < WINDOW:
            w = exp2((t-now)/HALF)
            signed += w if result else -w
            mass += w
    return (1 + signed / mass) * 0.5


def select(policy, p, last):
    if policy == "cold":
        return 0
    if policy == "greedy":
        return p.index(max(p))
    if policy == "round":
        rank = [floor(x * (COUNT+2) + 0.5) for x in p]
        return rank.index(max(rank))
    peak = max(p)
    near = [i for i, x in enumerate(p) if peak-x < 1/(COUNT+2)]
    # Additional exploratory variants after inspecting the initial four policies.
    if policy == "innovation":
        return next(i for i, x in enumerate(p) if x + (1-x)/(COUNT+3) >= peak)
    if policy == "positive":
        return p.index(peak) if peak > 0.5 else near[0]
    if policy == "recent":
        return max(near, key=last.__getitem__)
    if policy != "stable":
        raise ValueError(policy)
    return near[0]


def replay(policy, dt, rows):
    history = [deque(maxlen=COUNT) for _ in rows[0]]
    hits = changes = 0
    loss = 0.
    previous = None
    for n, row in enumerate(rows):
        now = n*dt
        # There is exactly one completed attempt per step in this scope.
        # Apply the global history limit even when a method has been idle.
        for h in history:
            while h and h[0][0] < (n - HISTORY)*dt:
                h.popleft()
        p = [predict(h, now) if policy != "cold" else 0.5 for h in history]
        last = [h[-1][0] if h and now-h[-1][0] < WINDOW else -1 for h in history]
        i = select(policy, p, last)
        ok = row[i]
        hits += ok
        changes += int(previous is not None and previous != i)
        previous = i
        loss += (p[i] - ok)**2
        history[i].append((now, ok))
    return dict(hits=hits, switches=changes, brier=loss / len(rows))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path)
    parser.add_argument("--holdout", action="store_true")
    args = parser.parse_args()
    policies = ("cold", "greedy", "stable") if args.holdout else POLICIES
    groups = defaultdict(list)
    with args.out.open("x", encoding="utf-8", newline="\n") as out:
        for name, key, dt, rows in streams(args.holdout):
            scores = {policy: replay(policy, dt, rows) for policy in policies}
            groups[name].append(scores)
            print(json.dumps(dict(group=name, key=key, seconds=dt, scores=scores,
                                  feasible=sum(map(max, rows)))), file=out)
    print("group,streams,policy,hits,min,switches,brier,worst_vs_cold")
    for name, data in groups.items():
        for p in policies:
            print(name, len(data), p, round(fmean(d[p]["hits"] for d in data), 2),
                  min(d[p]["hits"] for d in data),
                  round(fmean(d[p]["switches"] for d in data), 2),
                  round(fmean(d[p]["brier"] for d in data), 4),
                  min(d[p]["hits"]-d["cold"]["hits"] for d in data), sep=",")


if __name__ == "__main__":
    main()
