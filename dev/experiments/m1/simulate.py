"""M1-C/D. Synthetic counterexamples only, with observed and potential outcomes."""
import argparse
import json
from collections import Counter
from itertools import product
from pathlib import Path
from random import Random
from statistics import mean

SEEDS = [41, 43, 47, 53, 59, 61, 67, 71, 73, 79]
REPS, CAP = 40, 32
CASES = ("shared", "confounded", "reversal", "delayed_MNAR", "no_signal")
MODELS = ("base", "transfer", "shuffle", "pool", "gate")
CELLS = list(product((0, 1), repeat=2))


def sample(r, case, i):
    c, easy, tie = (r.randrange(2) for _ in range(3))
    a = int(r.random() < ((.1 if easy else .9) if case == "confounded" else .5))
    preferred = c ^ int(case == "reversal" and i >= 440)
    if case == "confounded":
        prob = (.78, .96) if easy else (.04, .22)
    elif case == "no_signal":
        prob = (.65, .65)
    else:
        prob = (.80, .20) if preferred == 0 else (.20, .80)
    u = r.random()  # fixed, shared potential outcomes per target
    ys = (int(u < prob[0]), int(u < prob[1]))
    y = ys[a]
    missing_draw, delay_draw = r.random(), r.random()
    delay = 1 + int(12 * delay_draw)
    if case == "delayed_MNAR":
        delay = 1 + int(80 * delay_draw)
        if missing_draw >= (.12 if (a == c) == bool(y) else .95):
            delay = 10**9  # no report, never reclassified as failure
    return i, c, a, ys, tie, i + delay


def history(rows):
    # Only initial decisions eligible. Repeat deliveries and later actions are distinct.
    inbox, withdrawn = [], {}
    for i, c, a, ys, _, due in rows:
        event = (due, i, 0, c, a, ys[a])
        inbox.append(event)
        if i % 3 == 0:
            inbox.append(event)
        if not ys[a]:  # nonterminal setback, later attempted action, not a first decision
            inbox.append((due + 1, i, 1, c, 1-a, ys[1-a]))
        if i % 17 == 0:
            withdrawn[i, 0] = i + 14  # can precede a late report
    return inbox, withdrawn


def snapshot(inbox, withdrawn, cutoff):
    unique = {}
    for due, i, attempt, c, a, y in sorted(inbox):
        if due > cutoff or attempt or withdrawn.get((i, attempt), cutoff+1) <= cutoff:
            continue
        unique.setdefault(i, (c, a, y))
    return unique


def posterior(s, n, mu=.5):
    return (s + 2*mu) / (n + 2)


def estimate(labels):
    recent = labels[-CAP:]
    return posterior(0, 0, (1 + sum(recent)) / (2 + len(recent)))


def fit(train, rng):
    rows = list(train.values())
    mixed = {}
    for c in (0, 1):
        mixed[c] = [a for ctx, a, _ in rows if ctx == c]
        rng.shuffle(mixed[c])
    shuffled = [(c, mixed[c].pop(), y) for c, _, y in rows]
    def conditional(data):
        return {(c, a): estimate([y for ctx, act, y in data if (ctx, act) == (c, a)])
                for c, a in CELLS}
    naive = estimate([y for _, _, y in rows])
    return {"base": dict.fromkeys(CELLS, .5), "transfer": conditional(rows),
            "shuffle": conditional(shuffled), "pool": dict.fromkeys(CELLS, naive)}


def trial(case, seed, rep):
    key = seed * 10000 + rep
    rng = Random(key)
    train, valid, test = ([sample(rng, case, i) for i in range(lo, hi)]
                          for lo, hi in [(0, 240), (260, 420), (440, 760)])
    inbox, revoked = history(train)
    source = snapshot(inbox, revoked, 260)
    assert source == snapshot(inbox + inbox, revoked, 260)
    assert list(source) == [i for i, *_ in sorted(train, key=lambda row: (row[-1], row[0]))
                            if train[i][-1] <= 260 and i % 17]
    models = fit(source, Random(key + 10**7))
    use = {}
    for ctx in (0, 1):
        held = [(c, a, ys[a]) for _, c, a, ys, _, due in valid if due <= 440 and c == ctx]
        loss = {m: sum((p[c, a]-y)**2 for c, a, y in held) for m, p in models.items()}
        use[ctx] = ({a for _, a, _ in held} == {0, 1}
                    and all(loss["transfer"] < loss[m] for m in ("base", "shuffle", "pool")))
    models["gate"] = {(c, a): models["transfer"][c, a] if use[c] else .5 for c, a in CELLS}
    out = {}
    for model, p in models.items():
        t = Counter()
        for _, c, a, ys, tie, due in test:
            z = p[c, a]
            err = (z - ys[a])**2
            action = tie if p[c, 0] == p[c, 1] else int(p[c, 1] > p[c, 0])
            t["n"] += 1
            t["all_err"] += err
            t["reward"] += ys[action]
            t["changed"] += (z != .5)
            if due <= 780:
                t["seen"] += 1
                t["scored_changed"] += (z != .5)
                t["err"] += err
                t["worse"] += (err > .25)
        out[model] = t
    return out


def summarize(trials):
    report = {}
    for m in MODELS:
        t = sum((v[m] for v in trials), Counter())
        n, obs, k = t["n"], t["seen"], t["scored_changed"]
        report[m] = dict(n=n, resolved=obs, effective=k, worse=t["worse"],
            brier=t["err"]/obs, resolved_rate=obs/n, effective_share=k/n,
            changed_share=t["changed"]/n, negative_given_change=t["worse"]/k if k else None,
            negative_trial_rate=mean(v[m]["err"] > .25*v[m]["seen"] for v in trials),
            synthetic_full_logged_brier=t["all_err"]/n, synthetic_policy_reward=t["reward"]/n,
            synthetic_lift=(t["reward"]-sum(v["base"]["reward"] for v in trials))/n)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", required=True, type=Path, help="new JSON file outside the source tree")
    args = parser.parse_args()
    if args.out.exists():
        parser.error("output already exists")
    event = (5, 0, 0, 1, 0, 1)
    inbox = [event, event, (6, 0, 1, 1, 1, 0)]
    revoked = {(0, 0): 7}
    assert snapshot(inbox, revoked, 4) == snapshot(inbox, revoked, 7) == {}
    assert snapshot(inbox, revoked, 6) == {0: (1, 0, 1)}
    assert estimate([0]*20 + [1]*CAP) == (CAP+1)/(CAP+2)
    results = dict(seeds=SEEDS, repeats_per_seed=REPS, cap=CAP, cases={})
    for case in CASES:
        batches = [[trial(case, seed, rep) for rep in range(REPS)] for seed in SEEDS]
        results["cases"][case] = dict(pooled=summarize(sum(batches, [])),
            by_seed={seed: summarize(batch) for seed, batch in zip(SEEDS, batches)})
    # Two completions with identical observed feedback at the decision cutoff.
    results["wait"] = dict(immediate_success=45, immediate_setback=55, wait_success=6,
        wait_setback=40, pending=54, cost=.05,
        net_lift_bounds=[(6+x)/100-.05-.45 for x in (0, 54)])
    results["small_example"] = dict(base=[posterior(0, 1), posterior(1, 1)],
        transfer=[posterior(0, 1, estimate([1]*15)), posterior(1, 1, estimate([0]*15))])
    args.out.parent.mkdir(exist_ok=True, parents=True)
    with args.out.open("x", encoding="utf-8", newline="\n") as output:
        output.write(json.dumps(results, indent=2, allow_nan=False) + "\n")
    print("Done", len(SEEDS)*REPS*len(CASES), "trials")


if __name__ == "__main__":
    main()
