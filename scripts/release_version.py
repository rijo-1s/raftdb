#!/usr/bin/env python3
"""Keeps the version of every workspace crate in step with the release tag.

  python3 scripts/release_version.py check [--tag vX.Y.Z]
  python3 scripts/release_version.py set X.Y.Z

check  fails unless every workspace crate (Cargo.toml) and its Cargo.lock entry
       have the same version, and, with --tag, unless that version equals the
       tag without the leading "v".
set    writes one version to every workspace Cargo.toml and Cargo.lock entry.

See docs/versioning.md.
"""
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
SEMVER = re.compile(r"^\d+\.\d+\.\d+(-[0-9A-Za-z.-]+)?$")
PACKAGE = re.compile(r"^\[package\]\s*$(.*?)(?=^\[|\Z)", re.S | re.M)


def members():
    text = (ROOT / "Cargo.toml").read_text()
    block = re.search(r"members\s*=\s*\[(.*?)\]", text, re.S).group(1)
    return [ROOT / m / "Cargo.toml" for m in re.findall(r'"([^"]+)"', block)]


def read_package(path):
    block = PACKAGE.search(path.read_text()).group(1)
    name = re.search(r'^name\s*=\s*"([^"]+)"', block, re.M).group(1)
    version = re.search(r'^version\s*=\s*"([^"]+)"', block, re.M).group(1)
    return name, version


def lock_version(lock, name):
    m = re.search(
        r'\[\[package\]\]\nname = "%s"\nversion = "([^"]+)"\n(?!source)' % re.escape(name), lock
    )
    return m.group(1) if m else None


def check(tag):
    lock = (ROOT / "Cargo.lock").read_text()
    seen = {}
    problems = []
    for path in members():
        name, version = read_package(path)
        seen[name] = version
        locked = lock_version(lock, name)
        if locked != version:
            problems.append(f"{name}: Cargo.toml says {version}, Cargo.lock says {locked}")
    versions = set(seen.values())
    if len(versions) != 1:
        problems.append("workspace crates disagree: " + ", ".join(f"{n}={v}" for n, v in sorted(seen.items())))
    if tag:
        want = tag[1:] if tag.startswith("v") else tag
        if versions != {want}:
            problems.append(f"tag {tag} does not match the crate version {', '.join(sorted(versions))}")
    if problems:
        print("\n".join("FAIL: " + p for p in problems))
        return 1
    print(f"ok: {len(seen)} crates at {next(iter(versions))}" + (f", matches tag {tag}" if tag else ""))
    return 0


def set_version(version):
    if not SEMVER.match(version):
        print(f"FAIL: {version!r} is not MAJOR.MINOR.PATCH")
        return 1
    lock_path = ROOT / "Cargo.lock"
    lock = lock_path.read_text()
    for path in members():
        text = path.read_text()
        name, _ = read_package(path)
        m = PACKAGE.search(text)
        block = m.group(1)
        new_block = re.sub(r'^(version\s*=\s*")[^"]+(")', r"\g<1>%s\g<2>" % version, block, count=1, flags=re.M)
        path.write_text(text[: m.start(1)] + new_block + text[m.end(1):])
        lock, n = re.subn(
            r'(\[\[package\]\]\nname = "%s"\nversion = ")[^"]+("\n)(?!source)' % re.escape(name),
            r"\g<1>%s\g<2>" % version,
            lock,
        )
        if n != 1:
            print(f"FAIL: {name} not found exactly once in Cargo.lock; nothing further was changed")
            return 1
    lock_path.write_text(lock)
    return check(None)


def main(argv):
    if len(argv) >= 2 and argv[1] == "check":
        tag = argv[argv.index("--tag") + 1] if "--tag" in argv else None
        return check(tag)
    if len(argv) == 3 and argv[1] == "set":
        return set_version(argv[2])
    print(__doc__)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv))
