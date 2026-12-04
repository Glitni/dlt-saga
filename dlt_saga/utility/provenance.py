"""Describe where the running code came from, for the log file.

A version number alone doesn't identify the code that ran: an editable
checkout or a git install keeps the version of its last release, and a
package loaded from a ``packages.yml`` path has no version at all.
"""

import json
import subprocess
from functools import lru_cache
from importlib.metadata import (
    Distribution,
    PackageNotFoundError,
    distribution,
)
from pathlib import Path
from typing import List, Optional
from urllib.parse import urlparse
from urllib.request import url2pathname

_GIT_TIMEOUT_SECONDS = 5


def describe_distribution(name: str) -> str:
    """Version of an installed distribution and how it was installed.

    The install kind comes from the PEP 610 ``direct_url.json`` record, which
    an install from a package index doesn't write: such an install is
    described by its version alone. Its URL is never included, since a git
    URL can carry credentials.
    """
    try:
        dist = distribution(name)
    except PackageNotFoundError:
        return "not installed"
    return describe_installed(dist)


def describe_installed(dist: Distribution) -> str:
    """:func:`describe_distribution` for a distribution already in hand."""
    return ", ".join([dist.version, *_install_source(dist)])


def _install_source(dist: Distribution) -> List[str]:
    raw = dist.read_text("direct_url.json")
    if not raw:
        return []
    try:
        info = json.loads(raw)
    except ValueError:
        return []
    vcs = info.get("vcs_info")
    if isinstance(vcs, dict):
        commit = vcs.get("commit_id")
        kind = str(vcs.get("vcs") or "vcs")
        return [f"{kind} {commit[:12]}"] if commit else [kind]
    dir_info = info.get("dir_info")
    if isinstance(dir_info, dict):
        if not dir_info.get("editable"):
            return ["local directory"]
        # Only an editable install still runs the directory's code, so only
        # then does the checkout's commit describe it.
        checkout = _file_url_path(str(info.get("url") or ""))
        git = describe_git_checkout(checkout) if checkout else None
        return ["editable", git] if git else ["editable"]
    if "archive_info" in info:
        return ["archive"]
    return []


def _file_url_path(url: str) -> Optional[Path]:
    parsed = urlparse(url)
    if parsed.scheme != "file":
        return None
    return Path(url2pathname(parsed.path))


@lru_cache(maxsize=None)
def describe_git_checkout(path: Path) -> Optional[str]:
    """Commit of the git checkout holding ``path``, and whether files under it changed.

    ``None`` when ``path`` isn't in a git checkout or git can't be run, as in
    most containers.
    """
    try:
        result = subprocess.run(
            ["git", "-C", str(path), "status", "--porcelain=v2", "--branch", "--", "."],
            capture_output=True,
            encoding="utf-8",
            errors="replace",
            timeout=_GIT_TIMEOUT_SECONDS,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if result.returncode != 0:
        return None
    commit = None
    changed = False
    for line in result.stdout.splitlines():
        if line.startswith("# branch.oid "):
            commit = line.split()[2]
        elif line and not line.startswith("#"):
            changed = True
    if commit is None or commit == "(initial)":
        return None
    label = f"git {commit[:12]}"
    return f"{label} with uncommitted changes" if changed else label
