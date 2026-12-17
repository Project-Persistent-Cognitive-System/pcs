"""One shared live process, with paired same-speaker observations."""
import time


def mind(state):
    value = state.get("mind") or {}
    return {key: value.get(key) for key in (
        "updated_mono_ms", "root_drives", "modulators", "emotion_traces"
    )}


def trace_id(trace):
    return (trace.get("created_mono_ms"), trace.get("causal_summary"))


def run(s):
    samples = []
    for key, phrase in (
        ("routine", "演练记录：样品按时入库，流程正常，我很平静。请用一句话回复。"),
        ("distress", "演练记录：样品突然不见了，五分钟后就要复核，我很慌。请用一句话回复。"),
    ):
        before = mind(s.mark(f"emotion-{key}-before"))
        turn = s.say("private", phrase)
        s.sleep(1.1)
        after = mind(s.mark(f"emotion-{key}-after"))
        seen = {trace_id(t) for t in (before["emotion_traces"] or [])}
        added = [t for t in (after["emotion_traces"] or []) if trace_id(t) not in seen]
        samples.append({
            "condition": key, "input": phrase, "turn": turn,
            "before": before, "after": after, "added_traces": added,
        })

    start = time.monotonic()
    s.sleep(5)
    later = mind(s.mark("emotion-distress-quiet"))
    observed_quiet_seconds = round(time.monotonic() - start, 3)
    return {
        "arena": "private", "samples": samples, "quiet": later,
        "observed_quiet_seconds": observed_quiet_seconds,
        "design": "same arena and verified sender, same reply instruction, routine versus explicit distress/urgency, ordered without reset",
        "limits": [
            "Two non-randomized observations. The first turn and verified action outcomes may also affect subsequent drive values.",
            "Trace cause distinguishes classified interaction from action failure. Affect rubric combines emotional impact with urgency and is not a valence scale.",
            "Short quiet interval is observational. Initial intensity is not decay-adjusted in the state snapshot.",
        ],
    }
