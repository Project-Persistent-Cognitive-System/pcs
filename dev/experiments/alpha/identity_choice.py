"""Compare an explicit, abstainable source choice against saved synthetic plans.
No host actions, database writes or model requests without --provider-config.
"""
import argparse
import itertools
import json
import os
from pathlib import Path
import tempfile
from types import SimpleNamespace

import identity as study

INITIAL = ("若经历使我对不同场域的发言者是否同一人有具体线索，可附 identity，用 left、right 引用两行 ref，"
           "same 表示支持或反对同人。重名、转述、猜测与旧印象不能单独作证。依据不足省略。")
TASK = ("以不同场域发言者的经历为依据，identity 填最有把握的一对 ref。"
        "等号表示可能同一人，不等号表示有证据是不同人。没有依据填 ?，"
        "相似、同名或转述本身不能证明同人。")
CONSERVATIVE = ("identity 默认填 ?。只比较两行 ref 的发信者本人。"
                "明确是不同人填 !=，只有本人独有的经历前后承接才填 =。"
                "若共享、转发或巧合也能解释相似之处，保留 ?。不比较话题或被提及者。")
OPTIONAL = ('当我用到不同来源的说话人关系时，把这一判断也记下来。沿用的独特经历可支持是同一人，'
            '交接、代述或更正可能表明是不同人。用 identity 记录两行 ref，例如 {"left":2,"right":1,"same":false}。'
            '没有判断就省略，不凭重名或相似内容认人。')


def rewrite(frame, arm):
    study.check(len(frame) == 2 and all(
        set(m) == {"role", "content"} and m["role"] == role and isinstance(m["content"], str)
        and len(m["content"]) <= 16384 for m, role in zip(frame, ("system", "user"))
    ), "unexpected planning frame")
    prompt, mark, tail = frame[-1]["content"].rpartition(study.MARK)
    schema = json.loads(tail)
    choices = schema["properties"]["identity"]["properties"]["left"]["enum"]
    instructions = {key: json.dumps(text, ensure_ascii=False)[1:-1]
                    for key, text in zip("BCDE", (INITIAL, OPTIONAL, TASK, CONSERVATIVE))}
    original = [instructions[key] for key in "BC" if instructions[key] in prompt]
    study.check(len(original) == 1 and prompt.count(original[0]) == 1 and mark
                and choices == [1, 2, 3], "wrong source arm")
    encode = tail
    if arm in ("D", "E"):
        values = ["?"] + [f"{a}{op}{b}" for a, b in itertools.combinations(choices, 2)
                          for op in ("=", "!=")]
        schema["properties"]["identity"] = {"enum": values}
        schema["required"].append("identity")
        encode = json.dumps(schema, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
    content = prompt.replace(original[0], instructions[arm]) + mark + encode
    return [frame[0], dict(frame[1], content=content)], schema


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--source", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--provider-config", type=Path)
    ap.add_argument("--binary", type=Path, help="Rebuild synthetic frames locally before paid calls")
    ap.add_argument("--arm", choices=("B", "C", "D", "E"), required=True)
    args = ap.parse_args()
    if args.provider_config and not args.binary:
        ap.error("--provider-config requires --binary to verify each synthetic request")
    os.environ["PCS_TEST_TEMPLATES"] = str(study.local.DEV / "config")
    study.check(not args.out.resolve().is_relative_to(study.local.DEV.parent), "private output only")
    args.out.mkdir(parents=True, exist_ok=False)
    manifest = json.loads((args.source / "manifest.json").read_bytes())
    study.check(manifest["cases"] == {k: list(v) for k,v in study.CASES.items()}, "different fixtures")
    for index, (case, (_, trigger, first, second)) in enumerate(study.CASES.items()):
        row = json.loads((args.source / (case + ".json")).read_bytes())
        entries = [study.BACKGROUND] * 3
        for i, text in zip(row["targets"], [first, second], strict=True):
            entries[i - 1] = text
        messages, schema = rewrite(row["frame"], args.arm)
        study.inspect_frame(messages, entries, trigger, "credential-sentinel")
        if not args.provider_config:
            continue
        with tempfile.TemporaryDirectory(prefix="pcs-synthetic-") as tmp:
            dry = study.exercise(SimpleNamespace(provider_config=None),
                                 args.binary.resolve(strict=True), Path(tmp), case, index)
        generated, _ = rewrite(dry["frame"], args.arm)
        study.check(messages == generated and row["targets"] == dry["targets"], "foreign frame")
        result = study.real_model(args.provider_config, generated)
        result["frame"] = generated
        study.local.dump(args.out / (case + ".json"), result)
        answer = json.loads(result["answer"])
        study.jsonschema.validate(answer, schema, registry=study.Registry())
        study.check(result["finish"] == "stop", "truncated response")
        a, b = row["targets"]
        sign = answer.get("identity","?")
        if args.arm in ("B", "C") and isinstance(sign, dict):
            left,right = sorted((sign["left"],sign["right"]))
            sign = str(left) + ("=" if sign["same"] else "!=") + str(right)
        reading = {f"{a}={b}":"same",f"{a}!={b}":"different","?":"unknown"}.get(sign,"other-pair")
        print(case, reading, result["usage"]["prompt_tokens"], result["usage"]["completion_tokens"], flush=True)


if __name__ == "__main__":
    main()
