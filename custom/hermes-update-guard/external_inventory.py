"""Snapshot the fixed external code inventory when the owner runs the installer.

No privilege elevation, service commands, or source writes are performed here.
The destination must be new. Root-only dependency metadata stays in a private
snapshot; only its digest and metadata belong in the installer receipt.
"""

import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import stat
import tempfile


def _file(root, absolute):
    path = PurePosixPath(absolute)
    if not path.is_absolute() or ".." in path.parts or str(path) != absolute:
        raise ValueError("Invalid external inventory path")
    source = Path(root).joinpath(*path.parts[1:])
    for item in (source, *source.parents):
        if item == Path(root).parent:
            break
        if item.is_symlink():
            raise ValueError("Symlink in external inventory: " + str(item))
    if not stat.S_ISREG(source.stat().st_mode):
        raise ValueError("External inventory item is not a regular file: " + absolute)
    return source


def make_root_inventory(reference, destination, *, filesystem_root=Path("/")):
    """Return a verified private snapshot receipt; intended for the owner's installer."""
    reference_bytes = Path(reference).read_bytes()
    reference = json.loads(reference_bytes)
    expected = dict(reference["files"])
    for absolute in reference.get("unreadable", []):
        if absolute in expected:
            raise ValueError("Duplicate external inventory item")
        expected[absolute] = None
    destination = Path(destination).absolute()
    if destination.exists() or destination.is_symlink():
        raise ValueError("External snapshot destination already exists")
    destination.parent.mkdir(parents=True, exist_ok=True)
    observed = {}
    with tempfile.TemporaryDirectory(prefix=".hermes_ext-external-", dir=destination.parent) as temp:
        snapshot = Path(temp) / "snapshot"
        snapshot.mkdir(mode=0o700)
        for absolute, record in sorted(expected.items()):
            source = _file(filesystem_root, absolute)
            with source.open("rb") as handle:
                before = os.fstat(handle.fileno())
                content = handle.read()
                after = os.fstat(handle.fileno())
            current = source.stat()
            if (before.st_ino, before.st_size, before.st_mtime_ns, before.st_ctime_ns) != (
                    after.st_ino, after.st_size, after.st_mtime_ns, after.st_ctime_ns):
                raise ValueError("External source changed during snapshot: " + absolute)
            if (current.st_dev, current.st_ino) != (after.st_dev, after.st_ino):
                raise ValueError("External source was replaced during snapshot: " + absolute)
            sha = hashlib.sha256(content).hexdigest()
            mode = stat.S_IMODE(after.st_mode)
            snapshot_only = record is not None and record.get("snapshot_only", False)
            if record is not None:
                changed = sha != record["sha256"] and not snapshot_only
                changed |= after.st_uid != record["uid"] or mode != int(record["mode"], 8)
                changed |= "gid" in record and after.st_gid != record["gid"]
                if changed:
                    raise ValueError("External source differs from reviewed inventory: " + absolute)
            stored = snapshot / "files" / absolute.lstrip("/")
            stored.parent.mkdir(parents=True, exist_ok=True)
            stored.write_bytes(content)
            stored.chmod(0o600)
            observed[absolute] = {"sha256": sha, "bytes": len(content), "uid": after.st_uid,
                                  "gid": after.st_gid, "mode": oct(mode),
                                  "restore_policy": "review_state_before_restore" if snapshot_only else "source_version"}
        manifest = {"format": "hermes_ext-external-snapshot-v1", "files": observed,
                    "reference_sha256": hashlib.sha256(reference_bytes).hexdigest()}
        # The reviewed reference is frozen alongside the bytes; it is never read from live config.
        raw = (json.dumps(manifest, indent=2, sort_keys=True) + "\n").encode()
        (snapshot / "manifest.json").write_bytes(raw)
        (snapshot / "manifest.json").chmod(0o600)
        (snapshot / "reference.json").write_bytes(reference_bytes)
        (snapshot / "reference.json").chmod(0o600)
        if destination.exists() or destination.is_symlink():
            raise ValueError("External snapshot destination appeared during capture")
        snapshot.rename(destination)
    return {"path": str(destination), "files": len(observed),
            "manifest_sha256": hashlib.sha256(raw).hexdigest(), "source_changes": False}
