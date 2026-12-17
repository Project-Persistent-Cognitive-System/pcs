"""Summarize Windows llvm-cov DA lines. Uses tree-sitter 0.27.0 and tree-sitter-rust 0.24.2."""
from argparse import ArgumentParser
from collections import defaultdict
from difflib import SequenceMatcher
from hashlib import sha256
import json
from pathlib import Path
import re

import tree_sitter_rust
from tree_sitter import Language, Parser

PARSER = Parser(Language(tree_sitter_rust.language()))
TEST_ATTR = re.compile(rb"#\[\s*(cfg\s*\(\s*test\s*\)|(?:tokio::)?test\b)")
TREES = ("dev/crates", "dev/plugin-kit/crates")


def source_key(relative):
    """Canonicalize the SDK move only. Keep paths unique for matching and diffs."""
    return relative.as_posix().removeprefix("dev/").removeprefix("plugin-kit/")


def read_lcov(path, compiled_root):
    files = defaultdict(dict)
    key = None
    for line in path.read_text(encoding="utf8").splitlines():
        if line.startswith("SF:"):
            source = Path(line[3:])
            key = (source_key(source.relative_to(compiled_root))
                   if any(source.is_relative_to(compiled_root / tree) for tree in TREES) else None)
        if key and line.startswith("DA:"):
            number, count, *_ = line[3:].split(",")
            index = int(number)
            if index in files[key]:
                raise ValueError(f"ambiguous line {key}:{index}")
            files[key][index] = int(count)
    return files


def items(raw):
    tree = PARSER.parse(raw)
    if tree.root_node.has_error:
        raise ValueError("Rust syntax error in coverage input")
    excluded, functions = set(), []

    def visit(node):
        if node.type == "attribute_item" and TEST_ATTR.match(node.text):
            target = node.next_named_sibling
            while target and target.type in ("attribute_item", "line_comment", "block_comment"):
                target = target.next_named_sibling
            if target:
                excluded.update(range(node.start_point.row + 1, target.end_point.row + 2))
            return
        if node.start_point.row + 1 in excluded:
            return
        if node.type == "function_item":
            functions.append((node.start_point.row + 1, node.end_point.row + 1,
                              node.child_by_field_name("name").text.decode()))
        for child in node.named_children:
            visit(child)

    visit(tree.root_node)
    return excluded, functions


def sources(root):
    paths = {}
    for tree in TREES:
        for source in (root / tree).rglob("*.rs"):
            key = source_key(source.relative_to(root))
            if key in paths:
                raise ValueError(f"duplicate workspace member {key}")
            paths[key] = source
    return paths


def stat(values):
    total = len(values)
    count = sum(bool(i) for i in values)
    return dict(covered=count, lines=total, pct=round(100 * count / total, 3) if total else None)


def summarize(root, compiled_root, profile, reference=None):
    paths = sources(root)
    old = sources(reference) if reference else {}
    data = read_lcov(profile, compiled_root)
    if not data or set(data) - paths.keys():
        raise ValueError(f"mismatched sources and coverage {set(data) - paths.keys()}")
    legacy, production, changed = [], [], []
    crates = defaultdict(list)
    records = {}
    for key, file in sorted(paths.items()):
        raw = file.read_bytes()
        excluded, functions = items(raw)
        measured = {n: c for n, c in data.get(key, {}).items() if n not in excluded}
        legacy.extend(measured.values())
        # In both snapshots these are external test modules or examples, never linked
        # into the host or SDK libraries. Keep a separate count for the original scope.
        parts = Path(key).parts
        if parts[2] != "src" or "tests" in parts or file.name == "tests.rs":
            continue
        production.extend(measured.values())
        crates[parts[1]].extend(measured.values())
        delta = {}
        if reference is not None:
            before = old[key].read_bytes().splitlines() if key in old else []
            matcher = SequenceMatcher(None, before, raw.splitlines(), autojunk=False)
            modified = {n for op, _, _, a, b in matcher.get_opcodes()
                        if op in ("insert", "replace") for n in range(a + 1, b + 1)}
            delta = {n: c for n, c in measured.items() if n in modified}
            changed.extend(delta.values())
        missed = []
        for start, end, name in functions:
            hits = [v for k, v in measured.items() if start <= k <= end]
            if hits and not any(hits):
                missed.append([start, name, len(hits)])
        records[file.relative_to(root).as_posix()] = dict(
            **stat(measured.values()), sha256=sha256(raw).hexdigest(),
            unhit_functions=missed, uncovered=[n for n, c in measured.items() if not c],
            changed=stat(delta.values()), changed_uncovered=[n for n, c in delta.items() if not c])
    if len(crates) != 8 or any(not x for x in crates.values()):
        raise ValueError(f"missing crate coverage {list(crates)}")
    return dict(legacy=stat(legacy), production=stat(production),
                changed=stat(changed) if reference else None,
                crates={k: stat(v) for k, v in crates.items()},
                unmapped=[k for k, v in records.items() if not v["lines"]], files=records)


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("profile", type=Path, help="directory with coverage.lcov")
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[3])
    parser.add_argument("--compiled-root", type=Path, help="original path recorded in LCOV if moved")
    parser.add_argument("--reference", type=Path, help="optional clean preceding source snapshot")
    args = parser.parse_args()
    summary = summarize(args.root.resolve(), (args.compiled_root or args.root).resolve(),
                        args.profile / "coverage.lcov", args.reference)
    with (args.profile / "lines.json").open("x", encoding="utf8", newline="\n") as writer:
        json.dump(summary, writer, indent=2, ensure_ascii=False)
        writer.write("\n")
    print(json.dumps({k: v for k, v in summary.items() if k != "files"}))


if __name__ == "__main__":
    main()
