#!/usr/bin/env python3
"""Make a local, untracked source tree. No network, no deployment, no service startup."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import tempfile
import uuid

HERE = Path(__file__).resolve().parent
MARKER = re.compile(rb"__HC_([A-Z][A-Z0-9_]*)__")
NUMERIC = set("ACCOUNT_A ACCOUNT_B ACCOUNT_C ACCOUNT_D GROUP PEER_A PEER_B PEER_C ROOM".split())
LINKS = {"LINK_A", "LINK_B"}


def require(test, reason):
    if not test:
        raise SystemExit(reason)


def validate(key, text):
    if key in NUMERIC:
        require(re.fullmatch(r"[1-9][0-9]{0,17}", text) is not None, f"HC_{key} needs 1–18 nonzero-leading digits")
    elif key in LINKS:
        try:
            value = uuid.UUID(text)
        except ValueError:
            raise SystemExit(f"HC_{key} needs a canonical UUID") from None
        require(str(value) == text and value.int != 0, f"HC_{key} needs a nonzero lowercase UUID")
    elif key == "WEB_HOST":
        parts = text.split(".")
        require(2 <= len(parts) and len(text) <= 253 and all(
            re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", k) for k in parts
        ) and parts[-1].isalpha(), "HC_WEB_HOST needs a lowercase DNS name without protocol or port")
    else:
        raise SystemExit("Unrecognised parameter")
    return text.encode("ascii")


def render_bytes(src, params, names):
    def one(match):
        key = match.group(1).decode("ascii")
        names.add(key)
        # Syntax-check examples in memory only. They are never provided as defaults.
        if params is None:
            if key == "WEB_HOST":
                return b"workspace.invalid"
            if key in LINKS:
                return str(uuid.UUID(int=1 if key == "LINK_A" else 2)).encode()
            require(key in NUMERIC, "Unknown parameter")
            return str(1 + sorted(NUMERIC).index(key)).encode()
        require("HC_" + key in params, f"Missing HC_{key}")
        return validate(key, params["HC_" + key])
    return MARKER.sub(one, src)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--check", action="store_true", help="Verify sources without loading private parameters")
    mode.add_argument("--output", type=Path, help="Create a new directory outside the repository")
    args = parser.parse_args()
    catalog = HERE / "SOURCES.json"
    require(catalog.is_file() and not catalog.is_symlink(), "Missing or invalid source list")
    files = json.loads(catalog.read_text(encoding="utf-8"))
    require(isinstance(files, dict) and files, "Empty source list")
    target = tmp = None
    if args.output is not None:
        target = args.output.absolute()
        require(target.resolve() == target and not target.is_relative_to(HERE), "Use a plain path outside the source directory")
        require(not os.path.lexists(target) and target.parent.is_dir(), "Output must be new and have an existing parent")
        require(not any((d / ".git").exists() for d in target.parents), "Do not place private output in Git")
        os.umask(0o077)
        tmp = Path(tempfile.mkdtemp(prefix=".render-", dir=target.parent))
    names = set()
    processed = 0
    try:
        for rel, item in files.items():
            path = Path(rel)
            require(not path.is_absolute() and ".." not in path.parts and ".git" not in path.parts, "Refusing unsafe path")
            p = HERE / path
            require(p.resolve() == p and p.is_file() and p.stat().st_nlink == 1, f"Missing or linked file: {rel}")
            content = p.read_bytes()
            # Some Git clients normalize text line endings on checkout.
            if hashlib.sha256(content).hexdigest() != item["sha256"] and item["text"]:
                content = content.replace(b"\r\n", b"\n")
                if item.get("crlf"):
                    content = content.replace(b"\n", b"\r\n")
            require(hashlib.sha256(content).hexdigest() == item["sha256"], f"Checksum mismatch: {rel}")
            if item["template"]:
                content = render_bytes(content, None if args.check else os.environ, names)
                require(not MARKER.search(content), f"Unresolved parameter: {rel}")
            if item["custom"] and p.suffix == ".py":
                try:
                    compile(content, rel, "exec")
                except SyntaxError as exc:
                    raise SystemExit(f"Syntax error: {rel}, line {exc.lineno}") from None
            if tmp and rel != Path(__file__).name:
                q = tmp / path
                q.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
                with q.open("xb") as f:
                    f.write(content)
                q.chmod(0o700 if item["executable"] else 0o600)
            processed += 1
        if tmp:
            require(not os.path.lexists(target), "Output already exists")
            tmp.rename(target)
            tmp = None
        print("Verified files:", processed)
        print("Parameters:", " ".join("HC_" + n for n in sorted(names)))
    finally:
        if tmp:
            shutil.rmtree(tmp)


if __name__ == "__main__":
    main()
