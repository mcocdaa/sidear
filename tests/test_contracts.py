"""Cross-layer contract and drift guardrails (CLI flags, env vars, banned legacy symbols)."""

from __future__ import annotations

import argparse
import ast
import json
import re
import shlex
import tomllib
from pathlib import Path

from sidear.cli import build_parser

REPO_ROOT = Path(__file__).resolve().parents[1]
_ENV_PREFIXES = ("SIDEAR_", "DEEPSEEK_", "OPENAI_", "XFYUN_", "DASHSCOPE_", "QWEN_")
_ENV_EXAMPLE_KEY_RE = re.compile(r"^\s*#?\s*([A-Z][A-Z0-9_]+)\s*=", re.MULTILINE)
_RUST_ENV_RE = re.compile(
    r'(?:env\s*=\s*|var(?:_os)?\s*\(\s*)"((?:SIDEAR|DEEPSEEK|OPENAI|XFYUN)_[A-Z0-9_]+)"'
)


def _extract_python_env_reads(py_file: Path) -> set[str]:
    """Extract SIDEAR_*/DEEPSEEK_*/OPENAI_* keys read via os.environ/os.getenv/_has_env."""
    tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
    found: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            fn = node.func
            is_env_call = (
                (isinstance(fn, ast.Name) and fn.id == "_has_env")
                or (isinstance(fn, ast.Attribute) and fn.attr == "getenv")
                or (
                    isinstance(fn, ast.Attribute)
                    and fn.attr == "get"
                    and isinstance(fn.value, ast.Attribute)
                    and fn.value.attr == "environ"
                )
            )
            if is_env_call:
                for arg in node.args:
                    if (
                        isinstance(arg, ast.Constant)
                        and isinstance(arg.value, str)
                        and arg.value.startswith(_ENV_PREFIXES)
                    ):
                        found.add(arg.value)
        elif (
            isinstance(node, ast.Subscript)
            and isinstance(node.value, ast.Attribute)
            and node.value.attr == "environ"
            and isinstance(node.slice, ast.Constant)
            and isinstance(node.slice.value, str)
            and node.slice.value.startswith(_ENV_PREFIXES)
        ):
            found.add(node.slice.value)
    return found


def test_tauri_builds_and_embeds_the_shared_web_app() -> None:
    desktop = REPO_ROOT / "desktop"
    native = desktop / "src-tauri"
    web = REPO_ROOT / "web"
    config = json.loads((native / "tauri.conf.json").read_text(encoding="utf-8"))
    scripts = json.loads((web / "package.json").read_text(encoding="utf-8"))["scripts"]
    # Tauri runs hooks from the frontend directory but resolves assets from src-tauri.
    build = config["build"]
    for hook, script in (("beforeDevCommand", "dev"), ("beforeBuildCommand", "build")):
        npm, prefix, directory, run, target = shlex.split(build[hook])
        assert (npm, prefix, run, target) == ("npm", "--prefix", "run", script)
        assert (desktop / directory).resolve(strict=True) == web
        assert script in scripts
    assert (native / build["frontendDist"]).resolve() == web / "dist"


def test_dependency_direction_for_core_and_application_boundaries() -> None:
    source = REPO_ROOT / "src" / "sidear"
    boundaries = (
        "cli",
        "server",
        "app_sessions",
        "quality",
        "access",
        "diagnostics",
        "incident_store",
        "pairing",
    )
    files = [*source.joinpath("core").glob("*.py"), *(source / f"{name}.py" for name in boundaries)]
    for path in files:
        imports = set()
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if isinstance(node, ast.ImportFrom) and node.module:
                imports.update(f"{node.module}.{name.name}" for name in node.names)
            if isinstance(node, ast.Import):
                imports.update(name.name for name in node.names)
        for module in imports:
            if path.parent.name == "core" and module.startswith("sidear."):
                assert module.startswith("sidear.core."), (path.name, module)
            assert not module.startswith("sidear.processors."), (path.name, module)
            if path.stem in {"app_sessions", "pairing", "incident_store", "diagnostics"}:
                assert not module.startswith(("fastapi", "starlette")), (path.name, module)


def test_serve_cli_flags_documented_in_readmes() -> None:
    parser = build_parser()
    subparsers = next(a for a in parser._actions if isinstance(a, argparse._SubParsersAction))
    serve_parser = subparsers.choices["serve"]
    serve_flags = sorted(
        opt
        for action in serve_parser._actions
        for opt in action.option_strings
        if opt.startswith("--") and opt != "--help"
    )
    assert serve_flags

    for doc_name in ("README.md", "README_CN.md"):
        content = (REPO_ROOT / doc_name).read_text(encoding="utf-8")
        missing = [flag for flag in serve_flags if flag not in content]
        assert not missing, f"{doc_name} is missing `sidear serve` CLI flag(s): {missing}"


def test_env_vars_documented_in_env_example() -> None:
    referenced: set[str] = set()
    for py_file in (REPO_ROOT / "src" / "sidear").rglob("*.py"):
        referenced |= _extract_python_env_reads(py_file)
    rust_cfg = (REPO_ROOT / "sidear-io" / "src" / "config.rs").read_text(encoding="utf-8")
    referenced |= set(_RUST_ENV_RE.findall(rust_cfg))
    assert referenced

    env_example = (REPO_ROOT / ".env.example").read_text(encoding="utf-8")
    documented = set(_ENV_EXAMPLE_KEY_RE.findall(env_example))
    missing = sorted(referenced - documented)
    assert not missing, f".env.example is missing env var(s): {missing}"


def test_no_legacy_agy_or_deepseek_chat_in_src() -> None:
    forbidden = ("AgyStreamDriver", "deepseek-chat")
    offenders: list[str] = []
    for py_file in sorted((REPO_ROOT / "src" / "sidear").rglob("*.py")):
        text = py_file.read_text(encoding="utf-8")
        for token in forbidden:
            if token in text:
                offenders.append(f"{py_file.relative_to(REPO_ROOT)}: {token}")
    assert not offenders, f"Forbidden legacy symbol(s) found in src/sidear/: {offenders}"


def test_rust_builds_share_one_parallelism_limit() -> None:
    config = REPO_ROOT / ".cargo" / "config.toml"
    assert tomllib.loads(config.read_text(encoding="utf-8"))["build"]["jobs"] == 2
    for directory in ("sidear-io", "desktop", "desktop/src-tauri"):
        for name in ("config", "config.toml"):
            local = REPO_ROOT / directory / ".cargo" / name
            if local.is_file():
                settings = tomllib.loads(local.read_text(encoding="utf-8"))
                assert "jobs" not in settings.get("build", {}), local


def test_version_single_source_of_truth() -> None:
    from packaging.version import Version

    from sidear import __version__

    py_ver = tomllib.loads((REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"][
        "version"
    ]
    assert __version__ == py_ver
    native = REPO_ROOT / "desktop" / "src-tauri"
    desktop_ver = json.loads((native / "tauri.conf.json").read_text(encoding="utf-8"))["version"]
    for manifest in (REPO_ROOT / "sidear-io" / "Cargo.toml", native / "Cargo.toml"):
        cargo_ver = tomllib.loads(manifest.read_text(encoding="utf-8"))["package"]["version"]
        assert cargo_ver == desktop_ver, manifest
        assert str(Version(cargo_ver)) == py_ver, manifest


def test_unselected_processors_stay_unloaded() -> None:
    import subprocess
    import sys

    # Fresh process, unaffected by test discovery importing other plugins.
    subprocess.run(
        [
            sys.executable,
            "-c",
            """
import sys
from sidear.composition import ServeConfig, build_runtime
from sidear.providers import select_asr
for mode in ("none", "mock"):
    build_runtime(ServeConfig(asr_factory=select_asr(mode)))
    loaded = {m for m in sys.modules if m.startswith("sidear.processors.")}
    assert loaded == ({"sidear.processors.mock_asr"} if mode == "mock" else set()), loaded
""",
        ],
        check=True,
    )
