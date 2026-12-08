#!/usr/bin/env python3
"""Audit YFM tutorial files against yandex-cloud/docs commit 2a674ee8.

Verifies:
1. All {{ preset_vars }} exist in 2a674ee8:ru/presets.yaml.
2. All relative Markdown links and #anchors resolve to real files/anchors in 2a674ee8
   (or within the authored tutorial itself).
3. All {% include ... %} targets in wrapper files resolve cleanly.
4. UTF-8 encoding, 0 CRLF line endings, no trailing periods in Markdown headings,
   and <br/> (not literal \\n) inside Mermaid diagrams.
"""

from __future__ import annotations

import argparse
import os
import posixpath
import re
import subprocess
import sys
from pathlib import Path

import yaml

DEFAULT_REPO = os.environ.get("YANDEX_CLOUD_DOCS_REPO", "")
DEFAULT_COMMIT = "2a674ee8"
PROJECT_ROOT = Path(__file__).resolve().parents[1]
YFM_ROOT = PROJECT_ROOT / "docs" / "yandex-cloud"

YFM_FILES = [
    "ru/_tutorials/dataplatform/spqr-fault-tolerant-cell-architecture.md",
    "ru/tutorials/dataplatform/spqr-fault-tolerant-cell-architecture.md",
    "ru/managed-spqr/tutorials/spqr-fault-tolerant-cell-architecture.md",
]

EXTRA_LF_FILES = [
    "TOC-PATCHES.md",
]

VAR_RE = re.compile(r"\{\{\s*([a-zA-Z0-9_.-]+)\s*\}\}")
LINK_RE = re.compile(r"(?<!!)\[[^\]]+\]\(([^)]+)\)")
INCLUDE_RE = re.compile(r"\{%\s*include(?:\s+notitle)?\s+\[[^\]]*\]\(([^)]+)\)\s*%\}")
ANCHOR_RE = re.compile(r"\{#([a-zA-Z0-9_.-]+)\}")
HEADING_RE = re.compile(r"^#{1,6}\s+(.+?)(?:\s+\{#[^}]+\})?\s*$")
MERMAID_BLOCK_RE = re.compile(r"```mermaid\n(.*?)```", re.DOTALL)


def git_show(repo: str, commit: str, rel_path: str) -> str | None:
    proc = subprocess.run(
        ["git", "-C", repo, "show", f"{commit}:{rel_path}"],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        check=False,
    )
    if proc.returncode != 0:
        return None
    return proc.stdout


def load_preset_keys(repo: str, commit: str) -> set[str]:
    raw = git_show(repo, commit, "ru/presets.yaml")
    if raw is None:
        raise RuntimeError(f"Could not read {commit}:ru/presets.yaml from {repo}")
    loader = getattr(yaml, "CSafeLoader", yaml.SafeLoader)
    parsed = yaml.load(raw, Loader=loader)
    keys: set[str] = set()

    def walk(obj: object, prefix: str = "") -> None:
        if isinstance(obj, dict):
            for k, v in obj.items():
                full = f"{prefix}.{k}" if prefix else str(k)
                keys.add(full)
                walk(v, full)

    for scope in ("default",):
        if isinstance(parsed, dict) and scope in parsed:
            walk(parsed[scope])
    return keys


def anchor_exists(
    repo: str,
    commit: str,
    rel_path: str,
    anchor: str,
    doc_text: str,
    cache: dict[str, set[str]],
) -> bool:
    if rel_path not in cache:
        cache[rel_path] = set(ANCHOR_RE.findall(doc_text))
    if anchor in cache[rel_path]:
        return True
    base_dir = posixpath.dirname(rel_path)
    for inc in INCLUDE_RE.findall(doc_text):
        inc_path = inc.split("#", 1)[0]
        resolved = posixpath.normpath(posixpath.join(base_dir, inc_path))
        inc_content = git_show(repo, commit, resolved)
        if inc_content:
            found = set(ANCHOR_RE.findall(inc_content))
            cache[rel_path].update(found)
            if anchor in found:
                return True
    return False


def strip_fenced_code(text: str) -> str:
    out: list[str] = []
    in_fence = False
    for line in text.splitlines():
        if line.strip().startswith("```"):
            in_fence = not in_fence
            continue
        if not in_fence:
            out.append(line)
    return "\n".join(out)


def audit(repo: str, commit: str) -> tuple[list[str], dict[str, int]]:
    errors: list[str] = []
    preset_keys = load_preset_keys(repo, commit)
    anchor_cache: dict[str, set[str]] = {}

    stats = {
        "files_checked": 0,
        "vars_checked": 0,
        "links_checked": 0,
        "includes_checked": 0,
    }

    for extra_rel in EXTRA_LF_FILES:
        extra_path = YFM_ROOT / Path(extra_rel)
        if extra_path.is_file() and b"\r\n" in extra_path.read_bytes():
            errors.append(f"CRLF detected in {extra_rel}")

    for rel in YFM_FILES:
        file_path = YFM_ROOT / Path(rel)
        if not file_path.is_file():
            errors.append(f"Missing expected YFM file: {rel}")
            continue

        raw_bytes = file_path.read_bytes()
        if b"\r\n" in raw_bytes:
            errors.append(f"CRLF detected in {rel}")

        text = raw_bytes.decode("utf-8")
        stats["files_checked"] += 1
        local_anchors = set(ANCHOR_RE.findall(text))
        base_dir = posixpath.dirname(rel)

        # Check Mermaid diagrams use <br/> rather than literal \n
        for match in MERMAID_BLOCK_RE.finditer(text):
            if r"\n" in match.group(1):
                errors.append(f"Mermaid block uses literal \\n instead of <br/> in {rel}")

        # Check headings have no trailing periods
        prose = strip_fenced_code(text)
        for line in prose.splitlines():
            m = HEADING_RE.match(line)
            if m and m.group(1).strip().endswith("."):
                errors.append(f"Heading ends with period in {rel}: {line}")

        # Check all {{ vars }} exist in presets.yaml
        for var in VAR_RE.findall(text):
            stats["vars_checked"] += 1
            if var not in preset_keys:
                errors.append(f"Unknown preset variable '{{{{ {var} }}}}' in {rel}")

        # Check {% include %} targets
        for inc in INCLUDE_RE.findall(prose):
            stats["includes_checked"] += 1
            inc_path = inc.split("#", 1)[0]
            resolved = posixpath.normpath(posixpath.join(base_dir, inc_path))
            local_target = YFM_ROOT / Path(resolved)
            if not local_target.is_file() and git_show(repo, commit, resolved) is None:
                errors.append(f"Broken include in {rel}: {inc} -> {resolved}")

        # Check relative Markdown links and anchors (skip external URLs and include syntax)
        prose_without_includes = INCLUDE_RE.sub("", prose)
        for target in LINK_RE.findall(prose_without_includes):
            if target.startswith(("http://", "https://", "mailto:")):
                continue
            if "{{" in target:
                continue
            stats["links_checked"] += 1
            if target.startswith("#"):
                anchor = target[1:]
                if anchor not in local_anchors:
                    errors.append(f"Broken internal anchor '#{anchor}' in {rel}")
                continue

            if "#" in target:
                path_part, anchor = target.split("#", 1)
            else:
                path_part, anchor = target, None

            resolved = posixpath.normpath(posixpath.join(base_dir, path_part))
            doc_text = git_show(repo, commit, resolved)
            if doc_text is None:
                errors.append(f"Broken relative link in {rel}: {target} -> {resolved}")
                continue
            if anchor and not anchor_exists(
                repo, commit, resolved, anchor, doc_text, anchor_cache
            ):
                errors.append(
                    f"Broken anchor '#{anchor}' in link '{target}' (file {resolved}) from {rel}"
                )

    return errors, stats


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Audit YFM files against yandex-cloud/docs")
    parser.add_argument(
        "--repo",
        default=DEFAULT_REPO,
        help="Path to local yandex-cloud/docs clone (or set YANDEX_CLOUD_DOCS_REPO env var)",
    )
    parser.add_argument("--commit", default=DEFAULT_COMMIT)
    args = parser.parse_args(argv)

    if not args.repo:
        print(
            "Error: --repo (or YANDEX_CLOUD_DOCS_REPO environment variable) is required.",
            file=sys.stderr,
        )
        return 2

    errors, stats = audit(args.repo, args.commit)
    print(
        f"YFM audit stats: files={stats['files_checked']}, "
        f"vars={stats['vars_checked']}, links={stats['links_checked']}, "
        f"includes={stats['includes_checked']}, errors={len(errors)}"
    )
    if errors:
        for err in errors:
            print(f"ERROR: {err}", file=sys.stderr)
        return 1
    print("YFM audit PASSED.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
