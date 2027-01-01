#!/usr/bin/env python3
"""Derive the crates.io publish order from the workspace manifests, and check
that every crate which needs releasing can actually be released.

WHY THIS EXISTS. `cargo publish` resolves a `{ path, version }` dependency from
the **registry**, not from the path. So a workspace crate that has never been
published makes every dependent unpublishable — and `cargo` reports only the
*first* missing dependency it hits, so a chain of them arrives one failed
release at a time, months apart.

That is not hypothetical. `synapse-gateway v3.0.1` failed with
`no matching package named 'synapse-identity' found` while its Docker image
published fine; the fix added three crates to `release-libs.yml`, and the very
next `synapse-mcp` release failed with
`no matching package named 'synapse-registration-store' found` — because the
hand-written ordering note in that workflow listed only `synapse-gateway` as
the dependent, and `synapse-mcp` depends on it too.

The lesson is not "be more careful with the comment". It is that a dependency
graph maintained by hand in a comment drifts the moment someone adds a
dependency, and nothing checks it. This script is the check.

Usage:
    scripts/publish-order.py            # print the order
    scripts/publish-order.py --check    # exit 1 if a crate is unreleasable
"""

from __future__ import annotations

import argparse
import pathlib
import re
import sys

REPO = pathlib.Path(__file__).resolve().parent.parent
CRATES = REPO / "crates"

# Crates released by their own workflow rather than release-libs.yml.
BINARY_WORKFLOWS = {"synapse-gateway", "synapse-proxy"}


def crate_names() -> list[str]:
    return sorted(p.name for p in CRATES.iterdir() if (p / "Cargo.toml").is_file())


def section_of(text: str, offset: int) -> str:
    """The last `[section]` header at or before `offset`."""
    headers = [m for m in re.finditer(r"^\[([^\]]+)\]", text, re.M) if m.start() <= offset]
    return headers[-1].group(1) if headers else ""


def synapse_deps(crate: str) -> set[str]:
    """Sibling synapse-* crates this one depends on in a way that affects
    publishing.

    `[dev-dependencies]` are excluded: cargo strips a dev-dependency's version
    requirement when packaging, so an unpublished dev-only dependency does not
    block `cargo publish`. Normal and build dependencies do.
    """
    text = (CRATES / crate / "Cargo.toml").read_text(encoding="utf-8")
    found: set[str] = set()
    for m in re.finditer(r"^(synapse-[a-z0-9-]+)\s*=", text, re.M):
        name = m.group(1)
        if name == crate:
            continue
        if "dev-dependencies" in section_of(text, m.start()):
            continue
        found.add(name)
    return found


def topo_order(graph: dict[str, set[str]]) -> list[str]:
    order: list[str] = []
    state: dict[str, int] = {}

    def visit(node: str, stack: tuple[str, ...] = ()) -> None:
        if state.get(node) == 2:
            return
        if state.get(node) == 1:
            raise SystemExit(f"dependency cycle: {' -> '.join(stack + (node,))}")
        state[node] = 1
        for dep in sorted(graph.get(node, ())):
            visit(dep, stack + (node,))
        state[node] = 2
        order.append(node)

    for node in sorted(graph):
        visit(node)
    return order


def releasable_from_libs_workflow() -> set[str]:
    """Crate names `release-libs.yml` can publish, read from its dispatch
    options — the one list a human edits when adding a crate."""
    text = (REPO / ".github/workflows/release-libs.yml").read_text(encoding="utf-8")
    # `[ \t]` rather than `\s`: `\s` matches newlines, so a `\s*...\s*\n`
    # pattern lets one list item's trailing whitespace swallow the next item's
    # line break and the match stops early. The first version of this function
    # did exactly that and reported only the first two of six crates — a false
    # failure, from a check whose whole job is to be trustworthy.
    block = re.search(r"options:[ \t]*\n((?:[ \t]*-[ \t]*synapse-[a-z0-9-]+[ \t]*\n)+)", text)
    if not block:
        raise SystemExit("could not find the workflow_dispatch crate options in release-libs.yml")
    found = set(re.findall(r"-[ \t]*(synapse-[a-z0-9-]+)", block.group(1)))
    if not found:
        raise SystemExit("parsed an empty crate list from release-libs.yml options")
    return found


def crate_version(crate: str) -> str | None:
    """The version in a crate's own manifest — the only source of truth for it."""
    text = (CRATES / crate / "Cargo.toml").read_text(encoding="utf-8")
    m = re.search(r'^version = "([^"]+)"', text, re.M)
    return m.group(1) if m else None


# Pages carrying a hand-written `| [`crate`](#anchor) | X.Y.Z |` table row.
VERSION_TABLE_PAGES = [
    "docs/docs/internals/workspace-crates.md",
    "docs/i18n/es/docusaurus-plugin-content-docs/current/internals/workspace-crates.md",
]


def docs_version_drift() -> list[str]:
    """Rows whose stated version disagrees with the crate's manifest.

    This exists because that table has now gone stale twice in one day — once
    listing five crates when there were eight and claiming all were published,
    and again one release later with five of eight versions wrong. A version
    table is genuinely useful to a reader, so the answer is not to delete it but
    to stop it drifting silently, the same way the publish order is derived
    rather than restated.
    """
    problems: list[str] = []
    row = re.compile(r"^\| \[`(synapse-[a-z0-9-]+)`\]\(#[^)]+\) \| ([0-9]+\.[0-9]+\.[0-9]+) \|")
    for page in VERSION_TABLE_PAGES:
        path = REPO / page
        if not path.is_file():
            problems.append(f"{page}: missing")
            continue
        for line in path.read_text(encoding="utf-8").splitlines():
            m = row.match(line)
            if not m:
                continue
            crate, stated = m.group(1), m.group(2)
            actual = crate_version(crate)
            if actual is None:
                problems.append(f"{page}: row for unknown crate {crate}")
            elif stated != actual:
                problems.append(f"{page}: {crate} says {stated}, manifest says {actual}")
    return problems


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--check", action="store_true", help="exit 1 on an unreleasable crate")
    args = ap.parse_args()

    graph = {c: synapse_deps(c) for c in crate_names()}
    order = topo_order(graph)

    print("Publish order (dependencies first):")
    for i, crate in enumerate(order, 1):
        deps = ", ".join(sorted(graph[crate])) or "—"
        print(f"  {i}. {crate:<30} deps: {deps}")

    if not args.check:
        return 0

    # Anything another crate depends on must be publishable before it. Those
    # released by their own workflow are fine; the rest must be in
    # release-libs.yml.
    depended_on = {d for deps in graph.values() for d in deps}
    releasable = releasable_from_libs_workflow() | BINARY_WORKFLOWS
    missing = sorted(depended_on - releasable)

    failed = False

    if missing:
        print("\nERROR: these crates are depended on but cannot be released:", file=sys.stderr)
        for crate in missing:
            dependents = sorted(c for c, d in graph.items() if crate in d)
            print(f"  {crate}  (blocks: {', '.join(dependents)})", file=sys.stderr)
        print(
            "\nAdd each to .github/workflows/release-libs.yml — both the `tags:`\n"
            "list and the workflow_dispatch `options:` list. Without that, the\n"
            "first release of any dependent fails with\n"
            "`no matching package named '<crate>' found`.",
            file=sys.stderr,
        )
        failed = True
    else:
        print("\nOK: every depended-on crate is releasable.")

    drift = docs_version_drift()
    if drift:
        print("\nERROR: the docs version table disagrees with the manifests:", file=sys.stderr)
        for problem in drift:
            print(f"  {problem}", file=sys.stderr)
        print(
            "\nUpdate the table in docs/docs/internals/workspace-crates.md and its\n"
            "Spanish mirror. A version bump must move the table in the same change.",
            file=sys.stderr,
        )
        failed = True
    else:
        print("OK: the docs version table matches the manifests.")

    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
