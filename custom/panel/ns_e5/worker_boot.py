"""Lazy Worker-only startup. The Gateway and R33 chat need no PostgreSQL driver."""

import importlib
import importlib.machinery
import importlib.metadata
import stat
import sys
import threading
from pathlib import Path

SITE = Path("/opt/hermes_ext/contact-store/.venv/lib/python3.14/site-packages")
_lock = threading.Lock()


def _trusted(path, directory):
    info = path.lstat()
    expected = stat.S_ISDIR if directory else stat.S_ISREG
    if not expected(info.st_mode) or info.st_uid != 0 or info.st_mode & 0o022:
        raise ImportError("untrusted PostgreSQL driver")


class _DriverFinder:
    """Expose just these two names. Never add a whole third-party venv to sys.path."""

    @staticmethod
    def find_distributions(context=None):
        # psycopg asks importlib.metadata for its own version. No other wheel
        # (or site-packages .pth file) becomes importable by the Worker.
        name = getattr(context, "name", None)
        if name not in ("psycopg", "psycopg-binary", "psycopg_binary"):
            return iter(())
        query = importlib.metadata.DistributionFinder.Context(name=name, path=[str(SITE)])
        return importlib.metadata.MetadataPathFinder.find_distributions(query)

    @staticmethod
    def find_spec(fullname, path=None, target=None):
        if fullname in ("psycopg", "psycopg_binary"):
            spec = importlib.machinery.PathFinder.find_spec(fullname, [str(SITE)])
            if not spec or spec.origin != str(SITE / fullname / "__init__.py"):
                raise ImportError("unexpected PostgreSQL driver")
            return spec
        return None


def load_driver():
    if sys.version_info[:2] != (3, 14):
        raise ImportError("unexpected Worker Python")
    for path in (SITE, *SITE.parents):
        _trusted(path, True)
    for package in ("psycopg", "psycopg_binary"):
        root = SITE / package
        _trusted(root, True)
        _trusted(root / "__init__.py", False)
        for path in root.rglob("*"):
            _trusted(path, path.is_dir())
    for folder in ("psycopg-3.3.6.dist-info", "psycopg_binary-3.3.6.dist-info", "psycopg_binary.libs"):
        root = SITE / folder
        _trusted(root, True)
        for path in root.rglob("*"):
            _trusted(path, path.is_dir())
    finder = _DriverFinder()
    sys.meta_path.insert(0, finder)
    try:
        driver = importlib.import_module("psycopg")
        if driver.__version__ != "3.3.6" or driver.pq.__impl__ != "binary":
            raise ImportError("unexpected PostgreSQL driver version")
        for package in ("psycopg", "psycopg_binary"):
            if getattr(sys.modules.get(package), "__file__", None) != str(SITE / package / "__init__.py"):
                raise ImportError("unexpected PostgreSQL driver origin")
    finally:
        sys.meta_path.remove(finder)


def start_worker(server, executor, catalog, admission):
    """Install a lazy callback, never initialize Hermes or open a DB on startup."""
    handler = None

    def dispatch(actor, request):
        nonlocal handler
        if actor not in server.actors or admission(None).get("allowed") is not True:
            return {"ok": False, "error": "permission_unavailable"}
        with _lock:
            if handler is None:
                try:
                    load_driver()
                    from .transport import install_worker, worker_handler

                    install_worker(server, executor, catalog, admission)
                    handler = worker_handler
                except Exception:
                    return {"ok": False, "error": "not_configured"}
        return handler(server, actor, request)

    server.e5_dispatch = dispatch
