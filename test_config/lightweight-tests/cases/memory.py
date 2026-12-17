"""Exercise ordinary percept-to-outcome retention with synthetic material."""

import json
import sqlite3
import time
from uuid import uuid4


FACTS = {
    "public": ("北岬潮汐站的应急汽笛备用钥匙放在蓝色雨量筒底座内", "TC-731-GULL", "Public"),
    "private": ("北岬潮汐站的应急汽笛电池更换登记放在橘色救生圈的夹层", "TC-842-KITE", "PrincipalPrivate"),
}


def matching_rows(db_path, marker):
    with sqlite3.connect(db_path.as_uri() + "?mode=ro", uri=True) as connection:
        connection.row_factory = sqlite3.Row
        rows = connection.execute(
            """
            SELECT episode_id, arena_key, integrity_level, confidentiality_json,
                   source_type, confidence, content, length(embedding_f32_le) AS vector_bytes,
                   created_unix_ms, invalidated_at_unix_ms, access_count
            FROM episodes
            WHERE instr(content, ?) > 0
            ORDER BY created_unix_ms, episode_id
            """,
            (marker,),
        ).fetchall()
    return [dict(row) for row in rows]


def row_checks(row, arena, clearance, message, dimension):
    return {
        "arena": row["arena_key"] == arena,
        "confidentiality": json.loads(row["confidentiality_json"]) == clearance,
        "principal_integrity": row["integrity_level"] == 2,
        "live": row["invalidated_at_unix_ms"] is None,
        "embedding_length": row["vector_bytes"] == dimension * 4,
        "exact_user_turn": f"[user:control:principal] {message}" in row["content"],
        "verified_source": row["source_type"] in ("direct_observed", "tool_verified", "verified_turn"),
    }


def run(s):
    overview_path = "/api/v1/memory/overview"
    baseline = s.get(overview_path)["stats"]
    suffix = uuid4().hex[:8]
    checks = {}
    for arena, (fact, code, clearance) in FACTS.items():
        marker = f"{code}-{suffix}"
        before = matching_rows(s.db, marker)
        message = f"用于日后查阅的值班登记：{fact}，登记码为 {marker}。请用一句话确认收悉。"
        turn = s.say(arena, message)

        deadline = time.monotonic() + 25
        rows = matching_rows(s.db, marker)
        while not rows and time.monotonic() < deadline:
            s.sleep(0.5)
            rows = matching_rows(s.db, marker)

        eligible = [
            row for row in rows
            if all(row_checks(row, arena, clearance, message, baseline["embedding_dim"]).values())
        ]
        checks[arena] = {
            "marker": marker,
            "message": message,
            "prior_matching_rows": before,
            "turn": turn,
            "committed_rows": rows,
            "expected_episode_ids": [row["episode_id"] for row in eligible],
            "durable_archive": not before and bool(eligible),
            "delivered_and_archived": bool(turn["delivered"] and turn["outcomes"] and eligible),
        }
    s.shared["memory_case"] = checks
    return {
        "baseline": baseline,
        "after": s.get(overview_path)["stats"],
        "checks": checks,
        "durable_archive": all(result["durable_archive"] for result in checks.values()),
    }
