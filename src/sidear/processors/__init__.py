"""Sidear Processor plugins (ASR, fast-track LLM, streaming TTS, sandboxed Agent)."""

from sidear.processors.agent import (
    DEFAULT_AGENT_SYSTEM_PROMPT,
    AgentDriver,
    AgentProcessor,
    AgyStreamDriver,
    CodexAppServerDriver,
    build_scrubbed_env,
)
from sidear.processors.context_window import build_context_messages
from sidear.processors.deepseek_asr import (
    DEFAULT_ASR_PATH,
    DEFAULT_DEEPSEEK_BASE_URL,
    DeepSeekASRProcessor,
    pcm16_rms,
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

__all__ = [
    "DEFAULT_AGENT_SYSTEM_PROMPT",
    "DEFAULT_ASR_PATH",
    "DEFAULT_DEEPSEEK_BASE_URL",
    "AgentDriver",
    "AgentProcessor",
    "AgyStreamDriver",
    "ClauseSplitter",
    "CodexAppServerDriver",
    "DeepSeekASRProcessor",
    "LLMProcessor",
    "MockASRProcessor",
    "MockTTSBackend",
    "OpenAICompatTTSBackend",
    "TTSBackend",
    "TTSProcessor",
    "build_context_messages",
    "build_scrubbed_env",
    "make_notes_processor",
    "make_qa_processor",
    "make_secretary_processor",
    "pcm16_rms",
    "speak_stream",
]
