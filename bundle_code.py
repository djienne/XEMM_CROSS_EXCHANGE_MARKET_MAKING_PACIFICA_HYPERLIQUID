#!/usr/bin/env python3
"""
Bundle the main XEMM runtime source files into one Markdown document.

By default this collects the code used by the cross-exchange market making bot:
the root runtime config files plus Rust modules under src/, excluding src/bin
utility binaries. Use --profile all for a broader source-like repository dump.
"""

from __future__ import annotations

import argparse
import fnmatch
import re
import subprocess
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path


DEFAULT_OUTPUT = "code_bundle.md"

EXCLUDED_DIRS = {
    ".git",
    ".idea",
    ".mypy_cache",
    ".pytest_cache",
    ".ruff_cache",
    ".venv",
    ".vscode",
    "__pycache__",
    "build",
    "coverage",
    "dist",
    "docs",
    "node_modules",
    "target",
    "venv",
}

GENERATED_FILE_NAMES = {
    "code_bundle.md",
    "rust_code_collection.txt",
}

LOCKFILE_NAMES = {
    "Cargo.lock",
    "package-lock.json",
    "pnpm-lock.yaml",
    "yarn.lock",
}

PROJECT_FILE_NAMES = {
    ".dockerignore",
    ".env.example",
    ".gitignore",
    "Dockerfile",
    "docker-compose.yml",
    "package.json",
    "pyproject.toml",
    "requirements.txt",
    "tsconfig.json",
}

MAIN_RUNTIME_FILES = {
    ".env.example",
    "Cargo.toml",
    "Dockerfile",
    "config.json",
    "docker-compose.yml",
    "run_bot_loop_cargo.sh",
    "run_nohup.sh",
}

LANGUAGE_BY_EXTENSION = {
    ".bash": "bash",
    ".c": "c",
    ".cc": "cpp",
    ".cfg": "ini",
    ".cpp": "cpp",
    ".cs": "csharp",
    ".css": "css",
    ".env": "dotenv",
    ".go": "go",
    ".h": "c",
    ".hpp": "cpp",
    ".html": "html",
    ".java": "java",
    ".js": "javascript",
    ".json": "json",
    ".jsx": "jsx",
    ".kt": "kotlin",
    ".lua": "lua",
    ".md": "markdown",
    ".mjs": "javascript",
    ".ps1": "powershell",
    ".py": "python",
    ".rb": "ruby",
    ".rs": "rust",
    ".sh": "bash",
    ".sql": "sql",
    ".toml": "toml",
    ".ts": "typescript",
    ".tsx": "tsx",
    ".yaml": "yaml",
    ".yml": "yaml",
}

LANGUAGE_BY_NAME = {
    ".dockerignore": "dockerignore",
    ".env.example": "dotenv",
    ".gitignore": "gitignore",
    "Dockerfile": "dockerfile",
}


@dataclass(frozen=True)
class BundleFile:
    path: Path
    relative_path: str
    language: str
    size: int


@dataclass(frozen=True)
class SkippedFile:
    relative_path: str
    reason: str


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Bundle repository source files into a single Markdown file."
    )
    parser.add_argument(
        "--profile",
        choices=("main", "all"),
        default="main",
        help="Files to bundle: main XEMM runtime code or all source-like files. Default: main",
    )
    parser.add_argument(
        "-o",
        "--output",
        default=DEFAULT_OUTPUT,
        help=f"Output Markdown file path. Default: {DEFAULT_OUTPUT}",
    )
    parser.add_argument(
        "--root",
        default=Path(__file__).resolve().parent,
        type=Path,
        help="Repository root to scan. Default: the directory containing this script.",
    )
    parser.add_argument(
        "--include-docs",
        action="store_true",
        help="Include source-like files under docs directories.",
    )
    parser.add_argument(
        "--include-lockfiles",
        action="store_true",
        help="Include lockfiles such as Cargo.lock and package-lock.json.",
    )
    parser.add_argument(
        "--max-file-bytes",
        default=1_000_000,
        type=int,
        help="Skip files larger than this many bytes. Use 0 for no limit.",
    )
    parser.add_argument(
        "--include",
        action="append",
        default=[],
        metavar="GLOB",
        help="Extra relative path glob to include. Can be passed more than once.",
    )
    parser.add_argument(
        "--exclude",
        action="append",
        default=[],
        metavar="GLOB",
        help="Extra relative path glob to exclude. Can be passed more than once.",
    )
    parser.add_argument(
        "--list-only",
        action="store_true",
        help="Print the files that would be bundled without writing the output file.",
    )
    return parser.parse_args()


def git_file_list(root: Path) -> list[Path] | None:
    """Return git-tracked and untracked, non-ignored files when git is available."""
    try:
        result = subprocess.run(
            ["git", "-C", str(root), "ls-files", "--cached", "--others", "--exclude-standard"],
            check=False,
            capture_output=True,
            text=True,
        )
    except OSError:
        return None

    if result.returncode != 0:
        return None

    return [root / line for line in result.stdout.splitlines() if line.strip()]


def walked_file_list(root: Path) -> list[Path]:
    files: list[Path] = []
    for path in root.rglob("*"):
        if path.is_file():
            files.append(path)
    return files


def relative_posix(path: Path, root: Path) -> str:
    return path.relative_to(root).as_posix()


def matches_any_glob(relative_path: str, patterns: list[str]) -> bool:
    return any(fnmatch.fnmatch(relative_path, pattern) for pattern in patterns)


def has_excluded_dir(path: Path, root: Path, excluded_dirs: set[str]) -> bool:
    parts = path.relative_to(root).parts[:-1]
    return any(part in excluded_dirs for part in parts)


def language_for(path: Path) -> str:
    if path.name in LANGUAGE_BY_NAME:
        return LANGUAGE_BY_NAME[path.name]
    return LANGUAGE_BY_EXTENSION.get(path.suffix.lower(), "text")


def is_source_like(path: Path, include_lockfiles: bool, include_globs: list[str], root: Path) -> bool:
    relative_path = relative_posix(path, root)

    if matches_any_glob(relative_path, include_globs):
        return True
    if include_lockfiles and path.name in LOCKFILE_NAMES:
        return True
    if path.name in PROJECT_FILE_NAMES:
        return True
    return path.suffix.lower() in LANGUAGE_BY_EXTENSION and path.suffix.lower() != ".md"


def is_main_runtime_file(path: Path, root: Path, include_globs: list[str]) -> bool:
    relative_path = relative_posix(path, root)

    if matches_any_glob(relative_path, include_globs):
        return True
    if relative_path in MAIN_RUNTIME_FILES:
        return True
    if relative_path.startswith("src/bin/"):
        return False
    return relative_path.startswith("src/") and path.suffix.lower() == ".rs"


def is_probably_binary(path: Path) -> bool:
    sample = path.read_bytes()[:8192]
    return b"\0" in sample


def decode_text(path: Path) -> tuple[str, str | None]:
    data = path.read_bytes()
    if b"\0" in data:
        return "", "binary content"

    for encoding in ("utf-8-sig", "utf-8"):
        try:
            return data.decode(encoding), None
        except UnicodeDecodeError:
            continue

    return data.decode("utf-8", errors="replace"), "decoded with replacement characters"


def fence_for(content: str) -> str:
    longest_backtick_run = max((len(match.group(0)) for match in re.finditer(r"`+", content)), default=0)
    return "`" * max(3, longest_backtick_run + 1)


def markdown_link_text(text: str) -> str:
    return text.replace("\\", "\\\\").replace("[", "\\[").replace("]", "\\]").replace("`", "\\`")


def discover_files(
    root: Path,
    output_path: Path,
    profile: str,
    include_docs: bool,
    include_lockfiles: bool,
    max_file_bytes: int,
    include_globs: list[str],
    exclude_globs: list[str],
) -> tuple[list[BundleFile], list[SkippedFile]]:
    excluded_dirs = set(EXCLUDED_DIRS)
    if include_docs:
        excluded_dirs.discard("docs")

    candidates = git_file_list(root)
    if candidates is None:
        candidates = walked_file_list(root)

    bundle_files: list[BundleFile] = []
    skipped: list[SkippedFile] = []
    output_resolved = output_path.resolve()

    for path in sorted(candidates, key=lambda item: relative_posix(item.resolve(), root)):
        try:
            resolved = path.resolve()
            if not resolved.is_file():
                continue

            relative_path = relative_posix(resolved, root)

            if resolved == output_resolved:
                continue
            if path.name in GENERATED_FILE_NAMES:
                continue
            if path.name in LOCKFILE_NAMES and not include_lockfiles:
                continue
            if has_excluded_dir(resolved, root, excluded_dirs):
                continue
            if matches_any_glob(relative_path, exclude_globs):
                continue
            if profile == "main":
                should_include = is_main_runtime_file(resolved, root, include_globs)
            else:
                should_include = is_source_like(resolved, include_lockfiles, include_globs, root)

            if not should_include:
                continue

            size = resolved.stat().st_size
            if max_file_bytes and size > max_file_bytes:
                skipped.append(SkippedFile(relative_path, f"larger than {max_file_bytes} bytes"))
                continue
            if is_probably_binary(resolved):
                skipped.append(SkippedFile(relative_path, "binary content"))
                continue

            bundle_files.append(
                BundleFile(
                    path=resolved,
                    relative_path=relative_path,
                    language=language_for(resolved),
                    size=size,
                )
            )
        except (OSError, ValueError) as exc:
            display_path = str(path)
            try:
                display_path = relative_posix(path.resolve(), root)
            except (OSError, ValueError):
                pass
            skipped.append(SkippedFile(display_path, f"could not inspect: {exc}"))

    return bundle_files, skipped


def write_bundle(
    output_path: Path,
    root: Path,
    profile: str,
    bundle_files: list[BundleFile],
    skipped: list[SkippedFile],
) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)

    with output_path.open("w", encoding="utf-8", newline="\n") as out:
        out.write("# Code Bundle\n\n")
        out.write(f"- Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n")
        out.write(f"- Root: `{root}`\n")
        out.write(f"- Profile: `{profile}`\n")
        out.write(f"- Files bundled: {len(bundle_files)}\n")
        out.write(f"- Total source bytes: {sum(file.size for file in bundle_files)}\n\n")

        out.write("## Table of Contents\n\n")
        for index, file in enumerate(bundle_files, start=1):
            label = markdown_link_text(file.relative_path)
            out.write(f"- [{label}](#file-{index})\n")
        out.write("\n")

        for index, file in enumerate(bundle_files, start=1):
            content, warning = decode_text(file.path)
            fence = fence_for(content)

            out.write(f'<a id="file-{index}"></a>\n\n')
            out.write(f"## {index}. `{file.relative_path}`\n\n")
            out.write(f"- Language: `{file.language}`\n")
            out.write(f"- Size: `{file.size}` bytes\n")
            if warning:
                out.write(f"- Note: {warning}\n")
            out.write("\n")
            out.write(f"{fence}{file.language}\n")
            out.write(content)
            if content and not content.endswith("\n"):
                out.write("\n")
            out.write(f"{fence}\n\n")

        if skipped:
            out.write("## Skipped Files\n\n")
            for file in skipped:
                out.write(f"- `{file.relative_path}`: {file.reason}\n")


def main() -> int:
    args = parse_args()
    root = args.root.resolve()
    output_path = Path(args.output)
    if not output_path.is_absolute():
        output_path = root / output_path
    output_path = output_path.resolve()

    bundle_files, skipped = discover_files(
        root=root,
        output_path=output_path,
        profile=args.profile,
        include_docs=args.include_docs,
        include_lockfiles=args.include_lockfiles,
        max_file_bytes=args.max_file_bytes,
        include_globs=args.include,
        exclude_globs=args.exclude,
    )

    if args.list_only:
        for file in bundle_files:
            print(file.relative_path)
        if skipped:
            print("\nSkipped:")
            for file in skipped:
                print(f"{file.relative_path}: {file.reason}")
        return 0

    write_bundle(output_path, root, args.profile, bundle_files, skipped)
    print(f"Wrote {output_path}")
    print(f"Bundled {len(bundle_files)} files")
    if skipped:
        print(f"Skipped {len(skipped)} files")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
