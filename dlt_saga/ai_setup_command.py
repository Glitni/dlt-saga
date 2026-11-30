"""saga ai-setup — generate the AI context files for the current project.

Two files: ``saga_ai_context.md``, the hand-written guide shipped with the
package, and ``saga_config_reference.md``, every adapter, config key and command
available in the project, rendered from its config classes and the CLI.
"""

from __future__ import annotations

import hashlib
import logging
import re
from datetime import datetime, timezone
from importlib.metadata import version as pkg_version
from importlib.resources import files as pkg_files
from pathlib import Path

logger = logging.getLogger(__name__)

# The generated file names in the user's project root.
AI_CONTEXT_FILENAME = "saga_ai_context.md"
CONFIG_REFERENCE_FILENAME = "saga_config_reference.md"

# Embedded in the generated file to detect content changes across versions.
_TEMPLATE_HASH_PREFIX = "<!-- template-hash: "
_TEMPLATE_HASH_PATTERN = re.compile(r"<!-- template-hash: ([a-f0-9]+) -->")


def _get_saga_version() -> str:
    """Return the installed dlt-saga version, or 'unknown'."""
    try:
        return pkg_version("dlt-saga")
    except Exception:
        return "unknown"


def _read_template() -> str:
    """Read the AI context template shipped with the package."""
    template_path = pkg_files("dlt_saga") / "templates" / "ai_context.md"
    return template_path.read_text(encoding="utf-8")


def _template_hash(template: str) -> str:
    """Return a short hash of the raw template (before rendering)."""
    return hashlib.sha256(template.encode("utf-8")).hexdigest()[:12]


def _render_template(template: str, version: str) -> str:
    """Fill in version, date, and template hash placeholders."""
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    content_hash = _template_hash(template)
    rendered = template.replace("{version}", version).replace("{date}", now)
    # Append hash as an HTML comment at the end of the generated file.
    rendered += f"\n{_TEMPLATE_HASH_PREFIX}{content_hash} -->\n"
    return rendered


def _get_generated_hash(project_dir: Path) -> str | None:
    """Extract the template hash from an existing generated file, or None."""
    context_file = project_dir / AI_CONTEXT_FILENAME
    if not context_file.exists():
        return None
    try:
        content = context_file.read_text(encoding="utf-8")
        match = _TEMPLATE_HASH_PATTERN.search(content)
        if match:
            return match.group(1)
    except Exception:
        pass
    return None


def check_staleness(project_dir: Path) -> str | None:
    """Check if the generated AI context files are outdated.

    The guide is compared by the template hash embedded in it, so only a
    changed template warns — version-only bumps are silent. The config
    reference warns when `saga ai-setup` would change it, so a dlt-saga upgrade
    or a changed adapter package that alters what is available warns too, and
    an adapter that merely cannot be imported on this machine does not.

    Returns a warning message if stale, or None if up-to-date / not present.
    """
    generated_hash = _get_generated_hash(project_dir)
    if generated_hash is None:
        return None
    try:
        current_hash = _template_hash(_read_template())
    except Exception:
        return None
    if generated_hash != current_hash:
        current_version = _get_saga_version()
        return (
            f"saga_ai_context.md is outdated (template changed in v{current_version}). "
            f"Run `saga ai-setup` to update."
        )
    return _check_config_reference(project_dir)


def _check_config_reference(project_dir: Path) -> str | None:
    """Warn when the config reference is missing or `saga ai-setup` would change it."""
    reference_file = project_dir / CONFIG_REFERENCE_FILENAME
    if not reference_file.exists():
        return (
            f"{CONFIG_REFERENCE_FILENAME} is missing. Run `saga ai-setup` to "
            "generate it."
        )
    try:
        existing = reference_file.read_text(encoding="utf-8")
        current = _render_config_reference(existing)
    except Exception as exc:
        logger.debug("Config reference staleness check failed: %s", exc)
        return None
    if existing != current:
        return (
            f"{CONFIG_REFERENCE_FILENAME} is outdated (the available adapters, "
            "config keys or commands changed). Run `saga ai-setup` to update."
        )
    return None


def _render_config_reference(existing: str | None = None) -> str:
    from dlt_saga.utility.config_reference import render_config_reference

    return render_config_reference(existing)


def _read_if_present(path: Path) -> str | None:
    return path.read_text(encoding="utf-8") if path.exists() else None


def _write_text(path: Path, content: str) -> None:
    """Write with LF line endings on every platform, so the file is stable in git."""
    with open(path, "w", encoding="utf-8", newline="\n") as handle:
        handle.write(content)


def run_ai_setup(project_dir: Path | None = None) -> None:
    """Generate the AI context files and print setup instructions."""
    import typer

    if project_dir is None:
        project_dir = Path.cwd()

    version = _get_saga_version()
    template = _read_template()
    content = _render_template(template, version)

    _write_text(project_dir / AI_CONTEXT_FILENAME, content)
    reference_path = project_dir / CONFIG_REFERENCE_FILENAME
    _write_text(
        reference_path, _render_config_reference(_read_if_present(reference_path))
    )

    typer.echo(f"Generated {AI_CONTEXT_FILENAME} (dlt-saga v{version})")
    typer.echo(
        f"Generated {CONFIG_REFERENCE_FILENAME} (every adapter, config key and "
        "command available in this project)"
    )
    typer.echo("")
    typer.echo("Add this to your AI assistant's context file:")
    typer.echo("")
    typer.echo(
        "  When working with dlt-saga pipelines, pipeline configs, or the saga CLI,"
    )
    typer.echo("  read ./saga_ai_context.md for framework patterns and guidance.")
    typer.echo(
        "  To check whether an adapter, config key or command exists, look it up in"
    )
    typer.echo("  ./saga_config_reference.md instead of reading the dlt-saga source.")
    typer.echo("")
    typer.echo("Where to place it depends on your tool:")
    typer.echo(
        "  - AGENTS.md            (recommended — works with Claude Code, Copilot, Cursor, Windsurf, and 20+ others)"
    )
    typer.echo("  - Claude Code only:    .claude/CLAUDE.md")
    typer.echo("  - Cursor only:         .cursorrules")
    typer.echo("  - GitHub Copilot only: .github/copilot-instructions.md")
    typer.echo("  - Windsurf only:       .windsurfrules")
    typer.echo("")
    typer.echo(
        "Re-run `saga ai-setup` after upgrading dlt-saga or adding an adapter to "
        "keep both files current."
    )
