"""Sidear Processor plugins (ASR, fast-track LLM, streaming TTS, sandboxed Agent)."""

from sidear.core.audio_buffer import pcm16_rms
from sidear.processors.agent import (
    DEFAULT_AGENT_SYSTEM_PROMPT,
    AgentDriver,
    AgentProcessor,
    CodexAppServerDriver,
    build_scrubbed_env,
)
from sidear.processors.context_window import build_context_messages
from sidear.processors.deepseek_asr import (
    DEFAULT_ASR_PATH,
    DEFAULT_DEEPSEEK_BASE_URL,
    DeepSeekASRProcessor,
)
from sidear.processors.llm import (
    LLMProcessor,
    make_notes_processor,
    make_qa_processor,
    make_secretary_processor,
)
from sidear.processors.mock_asr import MockASRProcessor
from sidear.processors.tts import (
    ClauseSplitter,
    MockTTSBackend,
    OpenAICompatTTSBackend,
    TTSBackend,
    TTSProcessor,
    speak_stream,
)
from sidear.processors.xfyun_asr import (
    DEFAULT_XFYUN_ASR_URL,
    XfyunASRProcessor,
    build_xfyun_ws_url,
    parse_xfyun_result,
    resample_pcm16_mono,
)

__all__ = [
    "DEFAULT_AGENT_SYSTEM_PROMPT",
    "DEFAULT_ASR_PATH",
    "DEFAULT_DEEPSEEK_BASE_URL",
    "DEFAULT_XFYUN_ASR_URL",
    "AgentDriver",
    "AgentProcessor",
    "ClauseSplitter",
    "CodexAppServerDriver",
    "DeepSeekASRProcessor",
    "LLMProcessor",
    "MockASRProcessor",
    "MockTTSBackend",
    "OpenAICompatTTSBackend",
    "TTSBackend",
    "TTSProcessor",
    "XfyunASRProcessor",
    "build_context_messages",
    "build_scrubbed_env",
    "build_xfyun_ws_url",
    "make_notes_processor",
    "make_qa_processor",
    "make_secretary_processor",
    "parse_xfyun_result",
    "pcm16_rms",
    "resample_pcm16_mono",
    "speak_stream",
]
