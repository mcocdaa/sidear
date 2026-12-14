"""Built-in provider selection. Import optional implementations only when selected."""

from __future__ import annotations

import os
import shutil
from collections.abc import Sequence
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import urlparse

if TYPE_CHECKING:
    from sidear.core import Processor
    from sidear.processors import AgentDriver, TTSBackend

_LLM_PRESETS: tuple[str, ...] = ("notes", "qa", "secretary")
_HOSTED_LLM_DOMAINS: tuple[str, ...] = ("api.deepseek.com", "api.openai.com")
_HOSTED_TTS_DOMAINS: tuple[str, ...] = ("api.openai.com",)


def _has_xfyun_credentials() -> bool:
    return all(
        bool(os.environ.get(name, "").strip())
        for name in ("XFYUN_APP_ID", "XFYUN_API_KEY", "XFYUN_API_SECRET")
    )


def _resolve_asr_mode(mode: str | None) -> str:
    if mode is None or mode == "auto":
        if _has_xfyun_credentials():
            return "xfyun"
        return "deepseek" if os.environ.get("DEEPSEEK_API_KEY", "").strip() else "mock"
    return mode


def _parse_llm_presets(raw_values: Sequence[str] | None) -> tuple[str, ...]:
    """Normalize repeatable and/or comma-separated `--llm` presets, preserving order."""
    if not raw_values:
        return ()
    presets: list[str] = []
    seen: set[str] = set()
    allowed = ", ".join(_LLM_PRESETS)
    for item in raw_values:
        parts = [part.strip().lower() for part in item.split(",")]
        if not parts or any(not part for part in parts):
            raise ValueError(
                f"Invalid --llm preset specification: {item!r}. Choose from: {allowed}."
            )
        for preset in parts:
            if preset not in _LLM_PRESETS:
                raise ValueError(f"Unknown --llm preset: {preset!r}. Choose from: {allowed}.")
            if preset not in seen:
                seen.add(preset)
                presets.append(preset)
    return tuple(presets)


def _is_hosted_url(url: str, hosted_domains: tuple[str, ...]) -> bool:
    parsed = urlparse(url if "://" in url else f"https://{url}")
    host = (parsed.hostname or "").strip().lower()
    return any(host == domain or host.endswith(f".{domain}") for domain in hosted_domains)


def _has_env(*names: str) -> bool:
    return any(bool(os.environ.get(name, "").strip()) for name in names)


def _resolve_tts_backend(tts_mode: str, presets: Sequence[str]) -> TTSBackend | None:
    from sidear.processors.tts import (
        DEFAULT_TTS_BASE_URL,
        MockTTSBackend,
        OpenAICompatTTSBackend,
    )

    if tts_mode == "mock":
        return MockTTSBackend()
    if tts_mode == "openai":
        tts_base = (
            os.environ.get("SIDEAR_TTS_BASE_URL", "").strip()
            or os.environ.get("OPENAI_BASE_URL", "").strip()
            or DEFAULT_TTS_BASE_URL
        )
        if _is_hosted_url(tts_base, _HOSTED_TTS_DOMAINS) and not _has_env(
            "SIDEAR_TTS_API_KEY", "OPENAI_API_KEY"
        ):
            raise ValueError(
                "--tts openai requires SIDEAR_TTS_API_KEY or OPENAI_API_KEY when targeting "
                f"{tts_base} (set a custom SIDEAR_TTS_BASE_URL for keyless local TTS, "
                "or use --tts mock)."
            )
        return OpenAICompatTTSBackend()
    if tts_mode == "none":
        if "secretary" not in presets:
            return None
        tts_base_env = os.environ.get("SIDEAR_TTS_BASE_URL", "").strip()
        has_custom_tts_url = bool(tts_base_env) and not _is_hosted_url(
            tts_base_env, _HOSTED_TTS_DOMAINS
        )
        if _has_env("SIDEAR_TTS_API_KEY", "OPENAI_API_KEY") or has_custom_tts_url:
            return OpenAICompatTTSBackend()
        raise ValueError(
            "The 'secretary' --llm preset requires a TTS backend. "
            "Set SIDEAR_TTS_API_KEY, OPENAI_API_KEY, or a custom SIDEAR_TTS_BASE_URL, "
            "or pass --tts mock (or --tts openai)."
        )
    raise ValueError(f"Unsupported --tts mode: {tts_mode!r}. Choose 'none', 'openai', or 'mock'.")


def _validate_llm_credentials(presets: Sequence[str]) -> None:
    if not presets:
        return
    from sidear.processors.llm import DEFAULT_LLM_BASE_URL

    llm_base = (
        os.environ.get("SIDEAR_LLM_BASE_URL", "").strip()
        or os.environ.get("DEEPSEEK_BASE_URL", "").strip()
        or DEFAULT_LLM_BASE_URL
    )
    if _is_hosted_url(llm_base, _HOSTED_LLM_DOMAINS) and not _has_env(
        "SIDEAR_LLM_API_KEY", "DEEPSEEK_API_KEY"
    ):
        joined = ",".join(presets)
        raise ValueError(
            f"--llm {joined} requires SIDEAR_LLM_API_KEY or DEEPSEEK_API_KEY when targeting "
            f"{llm_base} (or set a custom SIDEAR_LLM_BASE_URL for a keyless local endpoint)."
        )


def _make_agent_driver(backend: str, *, driver: AgentDriver | None = None) -> AgentDriver:
    from sidear.processors.agent import CodexAppServerDriver

    if backend != "codex":
        raise ValueError(f"Unsupported --agent backend: {backend!r}. Choose 'codex'.")
    if driver is not None:
        return driver
    if shutil.which("codex") is None:
        raise FileNotFoundError(
            "Agent binary 'codex' was not found on PATH. Install Codex CLI or omit --agent."
        )
    return CodexAppServerDriver()


def _mock(emit_deltas: bool) -> Processor:
    from sidear.processors.mock_asr import MockASRProcessor

    return MockASRProcessor(emit_deltas=emit_deltas)


def _xfyun(emit_deltas: bool) -> Processor:
    from sidear.processors.xfyun_asr import XfyunASRProcessor

    if not _has_xfyun_credentials():
        raise RuntimeError(
            "XFYUN_APP_ID, XFYUN_API_KEY, and XFYUN_API_SECRET are required for --asr xfyun. "
            "Set them in .env / environment or use --asr deepseek / --asr mock."
        )
    return XfyunASRProcessor(emit_deltas=emit_deltas)


def _deepseek(emit_deltas: bool, *, diarize: bool = False) -> Processor:
    from sidear.processors.deepseek_asr import DeepSeekASRProcessor

    if not os.environ.get("DEEPSEEK_API_KEY", "").strip():
        raise RuntimeError(
            "DEEPSEEK_API_KEY is not set. Set it in .env / environment or use --asr mock."
        )
    split = None
    if diarize:
        from sidear.processors.speaker_turns import LocalSpeakerTurns

        model_dir = Path(
            os.environ.get("SIDEAR_SPEAKER_MODELS") or "~/.local/share/sidear/models"
        ).expanduser()
        split = LocalSpeakerTurns(
            embedding_model=str(model_dir / "embedding.onnx"),
            segmentation_model=str(model_dir / "segmentation.onnx"),
        ).split
    return DeepSeekASRProcessor(emit_deltas=emit_deltas, turn_splitter=split)


_ASR_FACTORIES = {
    "xfyun": _xfyun,
    "deepseek": _deepseek,
    "deepseek-diarized": lambda emit_deltas: _deepseek(emit_deltas, diarize=True),
    "mock": _mock,
}
ASR_MODES = tuple(_ASR_FACTORIES)


def make_asr(mode: str | None, *, emit_deltas: bool) -> Processor | None:
    resolved = _resolve_asr_mode(mode)
    if resolved == "none":
        return None
    factory = _ASR_FACTORIES.get(resolved)
    if factory is None:
        raise ValueError(f"Unsupported ASR mode: {resolved!r}")
    return factory(emit_deltas)
