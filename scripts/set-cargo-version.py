#!/usr/bin/env python3
"""Override the bytewax package version in Cargo.toml and Cargo.lock for RC builds.

Only accepts strict Cargo pre-release versions matching `X.Y.Z-rc.N` (N >= 1)
so non-prerelease versions cannot be injected accidentally.
"""

import re
import sys
from pathlib import Path
from typing import Sequence

_CARGO_RC_RE = re.compile(r"^\d+\.\d+\.\d+-rc\.[1-9]\d*$")
_VERSION_LINE_RE = re.compile(r'^(version\s*=\s*")[^"]+("[^\r\n]*(?:\r?\n)?)\Z')
_LOCK_ENTRY_RE = re.compile(
    r'(?m)^(\[\[package\]\]\r?\nname = "bytewax"\r?\nversion = ")[^"]+(")'
)


def _update_cargo_toml(path: Path, version: str) -> None:
    raw = path.read_bytes().decode("utf-8")
    in_package = False
    replaced = 0
    out_lines = []
    for line in raw.splitlines(keepends=True):
        stripped = line.strip()
        out_line = line
        if stripped.startswith("[") and stripped.endswith("]"):
            in_package = stripped == "[package]"
        elif in_package:
            match = _VERSION_LINE_RE.match(line)
            if match:
                out_line = f"{match.group(1)}{version}{match.group(2)}"
                replaced += 1
        out_lines.append(out_line)
    if replaced != 1:
        msg = f"Expected 1 [package] version in {path}, found {replaced}"
        raise RuntimeError(msg)
    path.write_bytes("".join(out_lines).encode("utf-8"))


def _update_cargo_lock(path: Path, version: str) -> None:
    raw = path.read_bytes().decode("utf-8")
    updated, count = _LOCK_ENTRY_RE.subn(rf"\g<1>{version}\g<2>", raw)
    if count != 1:
        msg = f"Expected 1 bytewax entry in {path}, found {count}"
        raise RuntimeError(msg)
    path.write_bytes(updated.encode("utf-8"))


def main(argv: Sequence[str]) -> int:
    """Validate and apply an RC Cargo version to Cargo.toml and Cargo.lock."""
    if len(argv) != 2:
        print(f"Usage: {argv[0]} <X.Y.Z-rc.N>", file=sys.stderr)
        return 2
    version = argv[1]
    if not _CARGO_RC_RE.fullmatch(version):
        print(
            f"Refusing non-RC Cargo version {version!r}; expected X.Y.Z-rc.N (N >= 1).",
            file=sys.stderr,
        )
        return 1
    _update_cargo_toml(Path("Cargo.toml"), version)
    _update_cargo_lock(Path("Cargo.lock"), version)
    print(f"Set bytewax Cargo version to {version}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
