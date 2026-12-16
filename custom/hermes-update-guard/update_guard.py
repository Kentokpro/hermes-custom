#!/usr/bin/env python3
"""Read-only live audit and offline candidate preparation; never updates live code."""

import argparse
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import stat
import subprocess
import tarfile
import tempfile


FORMAT = "hermes_ext-hermes-downstream-v1"


def fail(message):
    raise RuntimeError(message)


def digest(data):
    return hashlib.sha256(data).hexdigest()


def relative(value):
    if not isinstance(value, str):
        fail("Non-string package path")
    path = PurePosixPath(value)
    if (not value or path.is_absolute() or path.as_posix() != value
            or any(part in {"..", ".git"} for part in path.parts)):
        fail("Unsafe package path: " + repr(value))
    return path


def regular(root, rel):
    path = Path(root).joinpath(*relative(rel).parts)
    for item in (path, *path.parents):
        if item == Path(root).parent:
            break
        if item.is_symlink():
            fail("Symlink in managed file path: " + str(item))
    if not path.is_file():
        fail("Missing regular file: " + str(path))
    return path


def git(repo, *args, output=True):
    env = {key: value for key, value in os.environ.items()
           if not key.startswith("GIT_")}
    env["GIT_OPTIONAL_LOCKS"] = "0"
    env["GIT_NO_REPLACE_OBJECTS"] = "1"
    result = subprocess.run(
        ["git", "--no-pager", "-c", "core.fsmonitor=false", "-c", "core.hooksPath=/dev/null",
         "-c", "safe.directory=" + str(Path(repo).resolve()),
         "-C", str(repo), *args], env=env, check=False,
        stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    )
    if result.returncode:
        fail("Git read failed: " + args[0] + ": " + result.stderr.decode(errors="replace")[:500])
    return result.stdout if output else None


def paths(data):
    return {name.decode("utf-8") for name in data.split(b"\0") if name}


def load_bundle(directory):
    directory = Path(directory).resolve()
    manifest_file = regular(directory, "manifest.json")
    raw = manifest_file.read_bytes()
    manifest = json.loads(raw)
    if manifest.get("format") != FORMAT or not re.fullmatch(r"[0-9a-f]{40}", manifest.get("upstream_head", "")):
        fail("Unsupported bundle or missing upstream pin")
    records = manifest.get("files", [])
    if not records:
        fail("Bundle contains no files")
    names = set()
    for row in records:
        rel = relative(row["path"]).as_posix()
        if rel in names or row.get("kind") not in {"tracked", "extra"}:
            fail("Duplicate or unknown bundle record: " + rel)
        names.add(rel)
        if row.get("mode") not in {0o644, 0o755}:
            fail("Unsupported source file mode: " + rel)
        payload = regular(directory, "payload/" + rel)
        if digest(payload.read_bytes()) != row["sha256"]:
            fail("Bundle payload digest mismatch: " + rel)
        if row["kind"] == "tracked":
            base = regular(directory, "baseline/" + rel)
            if digest(base.read_bytes()) != row["base_sha256"]:
                fail("Bundle baseline digest mismatch: " + rel)
    patch = regular(directory, "hermes.patch")
    if digest(patch.read_bytes()) != manifest["patch_sha256"]:
        fail("Bundle patch digest mismatch")
    for support in manifest.get("support_files", []):
        if digest(regular(directory, support["path"]).read_bytes()) != support["sha256"]:
            fail("Bundle support digest mismatch: " + support["path"])
    return directory, manifest, digest(raw)


def audit(repo, bundle, *, installed=True):
    root, manifest, bundle_hash = load_bundle(bundle)
    repo = Path(repo).resolve()
    top = Path(git(repo, "rev-parse", "--show-toplevel").decode().strip()).resolve()
    if top != repo:
        fail("Pass the checkout root, not a subdirectory")
    head = git(repo, "rev-parse", "HEAD").decode().strip()
    if head != manifest["upstream_head"]:
        fail("Unreviewed upstream commit: " + head)
    if git(repo, "ls-files", "-u", "-z"):
        fail("Unmerged index: complete or abort the separate Git operation first")
    if git(repo, "diff", "--cached", "--name-only", "-z", "HEAD", "--"):
        fail("Staged changes require review before candidate preparation")
    for item in git(repo, "ls-files", "-v", "-z").split(b"\0"):
        if item and item[:2] != b"H ":
            fail("Git index has hidden/skip-worktree files; review it first")
    changed = paths(git(repo, "diff", "--no-ext-diff", "--no-textconv", "--no-renames", "--name-only", "-z", "HEAD", "--"))
    hash_key = "sha256" if installed else "preinstall_sha256"
    tracked = {row["path"] for row in manifest["files"]
               if row["kind"] == "tracked" and row[hash_key] != row["base_sha256"]}
    if changed != tracked:
        fail("Tracked changes differ from bundle: missing=" + repr(sorted(tracked - changed))
             + "; unexpected=" + repr(sorted(changed - tracked)))
    untracked = paths(git(repo, "ls-files", "--others", "--exclude-standard", "-z"))
    extras = {row["path"] for row in manifest["files"] if row["kind"] == "extra" and row[hash_key] is not None}
    if untracked != extras:
        fail("Untracked changes differ from bundle: missing=" + repr(sorted(extras - untracked))
             + "; unexpected=" + repr(sorted(untracked - extras)))
    for row in manifest["files"]:
        if row[hash_key] is None:
            path = repo.joinpath(*relative(row["path"]).parts)
            if path.exists() or path.is_symlink():
                fail("New project path is already occupied: " + row["path"])
            continue
        path = regular(repo, row["path"])
        live_mode = row.get("live_metadata", {}).get("mode", row["mode"])
        if digest(path.read_bytes()) != row[hash_key] or stat.S_IMODE(path.stat().st_mode) != live_mode:
            fail("Managed source drift: " + row["path"])
        for attr in ("uid", "gid"):
            expected = row.get("live_metadata", {}).get(attr)
            if expected is not None and getattr(path.stat(), "st_" + attr) != expected:
                fail("Managed source ownership drift: " + row["path"])
        if row["kind"] == "tracked" and digest(git(repo, "show", "HEAD:" + row["path"])) != row["base_sha256"]:
            fail("Git object differs from reviewed baseline: " + row["path"])
    return {"status": "source_verified" if installed else "preinstall_source_verified", "upstream_head": head, "bundle_sha256": bundle_hash,
            "tracked": len(tracked), "extra": len(extras),
            "scope": "Hermes tracked changes and nonignored untracked files; external inventory checked separately"}


def verify_candidate(candidate, bundle):
    root, manifest, bundle_hash = load_bundle(bundle)
    candidate = Path(candidate).resolve()
    receipt = json.loads(regular(candidate, "HERMES_EXT-CANDIDATE.json").read_text())
    if receipt.get("bundle_sha256") != bundle_hash or receipt.get("upstream_head") != manifest["upstream_head"]:
        fail("Candidate receipt does not identify this exact bundle")
    for row in manifest["files"]:
        path = regular(candidate, row["path"])
        if digest(path.read_bytes()) != row["sha256"] or stat.S_IMODE(path.stat().st_mode) != row["mode"]:
            fail("Candidate source drift: " + row["path"])
    return {"status": "candidate_source_verified", "bundle_sha256": bundle_hash,
            "acceptance": "Compatibility tests and root-operated deployment remain separate"}


def prepare(repo, bundle, output):
    checked = audit(repo, bundle)
    root, manifest, bundle_hash = load_bundle(bundle)
    output = Path(output).absolute()
    if output.exists() or output.is_symlink():
        fail("Output already exists; no files were replaced")
    resolved_output = output.resolve()
    if Path(repo).resolve() == resolved_output or Path(repo).resolve() in resolved_output.parents:
        fail("Candidate must be outside the live checkout")
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".hermes_ext-candidate-", dir=output.parent) as work:
        staging = Path(work) / "source"
        staging.mkdir()
        archive = Path(work) / "upstream.tar"
        archive.write_bytes(git(repo, "archive", "--format=tar", manifest["upstream_head"]))
        with tarfile.open(archive, "r:") as source:
            source.extractall(staging, filter="data")
        for row in manifest["files"]:
            destination = staging.joinpath(*relative(row["path"]).parts)
            if row["kind"] == "tracked":
                if digest(regular(staging, row["path"]).read_bytes()) != row["base_sha256"]:
                    fail("Candidate has unexpected pristine source: " + row["path"])
            elif destination.exists() or destination.is_symlink():
                fail("Upstream now owns a project module path: " + row["path"])
            for parent in destination.parents:
                if parent == staging:
                    break
                if parent.is_symlink():
                    fail("Candidate parent is a symlink: " + str(parent))
            destination.parent.mkdir(parents=True, exist_ok=True)
            destination.write_bytes(regular(root, "payload/" + row["path"]).read_bytes())
            destination.chmod(row["mode"])
        (staging / "HERMES_EXT-CANDIDATE.json").write_text(json.dumps({
            "format": "hermes_ext-hermes-candidate-v1", "upstream_head": checked["upstream_head"],
            "bundle_sha256": bundle_hash, "acceptance": "not_run", "live_changes": False,
        }, indent=2) + "\n")
        verify_candidate(staging, root)
        # Only the new private directory is published; the source checkout is never written.
        if output.exists() or output.is_symlink():
            fail("Output appeared during preparation; it was not replaced")
        staging.rename(output)
    return {"status": "candidate_prepared", "path": str(output), "live_changes": False,
            "acceptance": "not_run", "upstream_head": manifest["upstream_head"]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["bundle-check", "audit", "audit-before", "prepare", "verify-candidate"])
    parser.add_argument("--bundle", type=Path, default=Path(__file__).with_name("bundle"))
    parser.add_argument("--repo", type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.command == "bundle-check":
        _, manifest, bundle_hash = load_bundle(args.bundle)
        result = {"status": "bundle_verified", "files": len(manifest["files"]), "bundle_sha256": bundle_hash}
    elif args.command in {"audit", "audit-before"} and args.repo:
        result = audit(args.repo, args.bundle, installed=args.command == "audit")
    elif args.command == "prepare" and args.repo and args.output:
        result = prepare(args.repo, args.bundle, args.output)
    elif args.command == "verify-candidate" and args.output:
        result = verify_candidate(args.output, args.bundle)
    else:
        parser.error("audit needs --repo; prepare needs --repo and --output; verify-candidate needs --output")
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    try:
        main()
    except (RuntimeError, OSError, ValueError, KeyError, tarfile.TarError) as error:
        raise SystemExit("HermesExt guard: " + str(error))
