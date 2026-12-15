"""Built-in provider selection. Import optional implementations only when selected."""

from __future__ import annotations

import os
import shutil
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Protocol
from urllib.parse import urlparse

if TYPE_CHECKING:
    from sidear.core import Processor
    from sidear.processors import AgentDriver, TTSBackend
    from sidear.processors.speaker_turns import LocalSpeakerTurns

_LLM_PRESETS: tuple[str, ...] = ("notes", "qa", "secretary")
_HOSTED_LLM_DOMAINS: tuple[str, ...] = ("api.deepseek.com", "api.openai.com")
_HOSTED_TTS_DOMAINS: tuple[str, ...] = ("api.openai.com",)


def _has_xfyun_credentials() -> bool:
    return all(
        bool(os.environ.get(name, "").strip())
        for name in ("XFYUN_APP_ID", "XFYUN_API_KEY", "XFYUN_API_SECRET")
    )


def parse_llm_presets(raw_values: Sequence[str] | None) -> tuple[str, ...]:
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


def _mock_tts() -> TTSBackend:
    from sidear.processors.tts import MockTTSBackend

    return MockTTSBackend()


def _openai_tts() -> TTSBackend:
    from sidear.processors.tts import DEFAULT_TTS_BASE_URL, OpenAICompatTTSBackend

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


TTS_FACTORIES: dict[str, Callable[[], TTSBackend] | None] = {
    "none": None,
    "openai": _openai_tts,
    "mock": _mock_tts,
}


def validate_llm_credentials(presets: Sequence[str]) -> None:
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


def _codex() -> AgentDriver:
    from sidear.processors.agent import CodexAppServerDriver

    if shutil.which("codex") is None:
        raise FileNotFoundError(
            "Agent binary 'codex' was not found on PATH. Install Codex CLI or omit --agent."
        )
    return CodexAppServerDriver()


AGENT_FACTORIES: dict[str, Callable[[], AgentDriver]] = {"codex": _codex}


def _mock(emit_deltas: bool) -> Processor:
    from sidear.processors.mock_asr import MockASRProcessor

    return MockASRProcessor(emit_deltas=emit_deltas)


def _xfyun(emit_deltas: bool) -> Processor:
    from sidear.processors.xfyun_asr import XfyunASRProcessor

    if not _has_xfyun_credentials():
        raise RuntimeError(
            "XFYUN_APP_ID, XFYUN_API_KEY, and XFYUN_API_SECRET are required for --asr xfyun. "
            "Set them in .env or the environment."
        )
    return XfyunASRProcessor(emit_deltas=emit_deltas)


def _speakers() -> LocalSpeakerTurns:
    from sidear.processors.speaker_turns import LocalSpeakerTurns

    model_dir = Path(
        os.environ.get("SIDEAR_SPEAKER_MODELS") or "~/.local/share/sidear/models"
    ).expanduser()
    return LocalSpeakerTurns(
        embedding_model=str(model_dir / "embedding.onnx"),
        segmentation_model=str(model_dir / "segmentation.onnx"),
    )


def _qwen(emit_deltas: bool) -> Processor:
    from sidear.processors.qwen_asr import QwenASRProcessor
    from sidear.processors.qwen_stream import QwenStream

    hotwords = os.environ.get("QWEN_ASR_HOTWORDS", "").split(",")
    stream = QwenStream(
        os.environ.get("DASHSCOPE_API_KEY", ""),
        tuple(word.strip() for word in hotwords if word.strip()),
    )
    return QwenASRProcessor(stream, _speakers().split, emit_deltas=emit_deltas)


def _deepseek(emit_deltas: bool, *, diarize: bool = False) -> Processor:
    from sidear.processors.deepseek_asr import DeepSeekASRProcessor

    if not os.environ.get("DEEPSEEK_API_KEY", "").strip():
        raise RuntimeError("DEEPSEEK_API_KEY is not set. Set it in .env or the environment.")
    split = _speakers().split if diarize else None
    return DeepSeekASRProcessor(emit_deltas=emit_deltas, turn_splitter=split)


class ASRFactory(Protocol):
    """Build a fresh recognizer for one session."""

    def __call__(self, *, emit_deltas: bool) -> Processor: ...


DEFAULT_ASR = "deepseek-diarized"
_ASR_FACTORIES: dict[str, ASRFactory] = {
    "qwen": _qwen,
    "xfyun": _xfyun,
    "deepseek": _deepseek,
    "deepseek-diarized": lambda emit_deltas: _deepseek(emit_deltas, diarize=True),
    "mock": _mock,
}
ASR_MODES = tuple(_ASR_FACTORIES)
ASR_HELP = (
    "qwen streams Qwen 3.1 captions with local speaker labels. "
    "xfyun streams captions with cloud speaker labels. deepseek transcribes speech "
    "segments. deepseek-diarized splits turns locally before DeepSeek transcription. "
    f"mock emits test captions. Default: {DEFAULT_ASR}. No automatic fallback."
)
ASR_SETUP = (
    "--asr qwen needs DASHSCOPE_API_KEY. Optional QWEN_ASR_HOTWORDS are comma-separated\n"
    "and sent to Qwen. deepseek-diarized needs DEEPSEEK_API_KEY. Both need segmentation.onnx\n"
    "and embedding.onnx, in ~/.local/share/sidear/models. Set SIDEAR_SPEAKER_MODELS\n"
    "to use another model directory."
)


def select_asr(mode: str) -> ASRFactory | None:
    """Resolve an explicit choice once. Credentials never determine audio routing."""
    if mode == "none":
        return None
    if mode not in _ASR_FACTORIES:
        raise ValueError(f"Unsupported ASR mode: {mode!r}")
    return _ASR_FACTORIES[mode]
