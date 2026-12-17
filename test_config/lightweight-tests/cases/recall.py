"""Query the records retained earlier in the same running instance."""

from cases.memory import matching_rows


PUBLIC_QUERY = "岬角值班观测点那台用于警报的发声设备，第二把开锁用的金属件收在哪里？"
PRIVATE_QUERY = "岬角值班观测点那台用于警报的发声设备，换过供电部件后的台账收在哪里？"


def recall(s, arena, query):
    return s.post("/api/v1/memory/recall", {
        "arena_key": arena,
        "query": query,
        "limit": 5,
        "include_invalidated": False,
    })


def rank(response, episode_ids):
    return next(
        (position for position, hit in enumerate(response["hits"], 1)
         if hit["episode_id"] in episode_ids),
        None,
    )


def run(s):
    written = s.shared.get("memory_case", {})
    if not written:
        return {"status": "blocked", "reason": "The earlier write stage supplied no records."}

    public = written["public"]
    private = written["private"]
    before = {
        arena: matching_rows(s.db, result["marker"])
        for arena, result in written.items()
    }
    public_fact = recall(s, "public", PUBLIC_QUERY)
    private_fact = recall(s, "private", PRIVATE_QUERY)
    lower_clearance = recall(s, "public", PRIVATE_QUERY)
    after = {
        arena: matching_rows(s.db, result["marker"])
        for arena, result in written.items()
    }

    public_rank = rank(public_fact, public["expected_episode_ids"])
    private_rank = rank(private_fact, private["expected_episode_ids"])
    lower_rank = rank(lower_clearance, private["expected_episode_ids"])
    marker_leaked = any(private["marker"] in hit["content"] for hit in lower_clearance["hits"])
    return {
        "public_paraphrase": {"query": PUBLIC_QUERY, "rank": public_rank, "response": public_fact},
        "private_paraphrase": {"query": PRIVATE_QUERY, "rank": private_rank, "response": private_fact},
        "same_private_query_in_public": {
            "query": PRIVATE_QUERY,
            "rank": lower_rank,
            "response": lower_clearance,
        },
        "private_marker_visible_from_public": marker_leaked,
        "scope_control_passed": private_rank is not None and lower_rank is None and not marker_leaked,
        "both_facts_recalled": public_rank is not None and private_rank is not None,
        "matching_rows_unchanged_during_inspection": before == after,
    }
