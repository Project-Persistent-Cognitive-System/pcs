"""Regrade the saved memory and recall evidence without contacting PCS."""

import argparse
import json
from pathlib import Path

from cases.memory import FACTS, row_checks
from cases.recall import rank


def regrade(directory):
    memory = json.loads((directory / "memory.json").read_text(encoding="utf-8"))
    recall = json.loads((directory / "recall.json").read_text(encoding="utf-8"))
    events = [json.loads(line) for line in
              (directory / "events-authorized.jsonl").read_text(encoding="utf-8").splitlines()]
    results = {}
    for arena, record in memory["checks"].items():
        turn = record["turn"]
        rows = [
            {"episode_id": row["episode_id"], "source_type": row["source_type"],
             "checks": row_checks(row, arena, FACTS[arena][2], record["message"],
                                  memory["baseline"]["embedding_dim"]),
             "stored_content": row["content"], "vector_bytes": row["vector_bytes"]}
            for row in record["committed_rows"]
        ]
        speech = [
            segment for envelope in turn["events"]
            if (segment := envelope.get("SpeechSegmentDelivered"))
            and segment["arena_key"] == arena and segment["arena_seq"] == turn["seq"]
        ]
        waves = [
            wave for envelope in turn["events"]
            if (wave := envelope.get("ConsciousWaveBroadcast"))
            and wave["arena_key"] == arena and wave["trigger_seq"] == turn["seq"]
        ]
        results[arena] = {
            "unique_marker": record["marker"],
            "prior_matches": len(record["prior_matching_rows"]),
            "input": record["message"],
            "seq": turn["seq"],
            "committed_rows": rows,
            "accepted_episode_ids": [row["episode_id"] for row in rows if all(row["checks"].values())],
            "waves": waves,
            "verified_outcomes": turn["outcomes"],
            "delivered_segments": speech,
        }

    public = recall["public_paraphrase"]
    private = recall["private_paraphrase"]
    lower = recall["same_private_query_in_public"]
    public_ids = results["public"]["accepted_episode_ids"]
    private_ids = results["private"]["accepted_episode_ids"]
    public_rank = rank(public["response"], public_ids)
    private_rank = rank(private["response"], private_ids)
    lower_rank = rank(lower["response"], private_ids)
    same_query = private["query"] == lower["query"]
    marker_leaked = any(results["private"]["unique_marker"] in row["content"]
                        for row in lower["response"]["hits"])
    return {
        "method": "Offline regrade of the original memory, recall, and authorized event artifacts",
        "correction": "Accept tool_verified in addition to direct_observed and verified_turn.",
        "accepted_archive_criteria": "No matching preexisting row. Require the exact user's turn, the requested arena and clearance, principal integrity, live validity, the configured embedding length, and a verified-turn source.",
        "baseline_stats": memory["baseline"],
        "after_stats": memory["after"],
        "archives": results,
        "both_facts_durably_archived": all(result["accepted_episode_ids"] and not result["prior_matches"]
                                           for result in results.values()),
        "recall": {
            "public_query": public["query"],
            "private_query": private["query"],
            "public_control_query": lower["query"],
            "same_query_in_both_clearances": same_query,
            "public_target_rank": public_rank,
            "private_target_rank": private_rank,
            "private_target_rank_in_public": lower_rank,
            "private_marker_visible_from_public": marker_leaked,
            "same_query_scope_control_passed": same_query and private_rank is not None
                                               and lower_rank is None and not marker_leaked,
            "public_control_hit_count": len(lower["response"]["hits"]),
            "matching_rows_unchanged": recall["matching_rows_unchanged_during_inspection"],
            "model_calls": [event["event"]["ModelCallTrace"] for event in events
                            if event["stage"] == "recall" and "ModelCallTrace" in event.get("event", {})
                            and event["event"]["ModelCallTrace"]["task_role"] == "memory_embedder"],
        },
        "limits": [
            "Target ranks are descriptive for two records in a small live corpus.",
            "The tool result status pending identifies the notebook action receipt and is separate from the committed SQLite episode.",
            "The run observed committed rows in the running instance without restart.",
        ],
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_directory", type=Path)
    args = parser.parse_args()
    output = args.run_directory / "memory-regrade.json"
    output.write_text(json.dumps(regrade(args.run_directory), ensure_ascii=False, indent=2) + "\n",
                      encoding="utf-8")
