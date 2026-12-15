"""Public plugin exports. Resolving one plugin must not import the others."""

from importlib import import_module
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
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
    from sidear.processors.qwen_asr import QwenASRProcessor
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
    )

_MODULES = {
    "DEFAULT_AGENT_SYSTEM_PROMPT": "agent",
    "AgentDriver": "agent",
    "AgentProcessor": "agent",
    "CodexAppServerDriver": "agent",
    "build_scrubbed_env": "agent",
    "build_context_messages": "context_window",
    "DEFAULT_ASR_PATH": "deepseek_asr",
    "DEFAULT_DEEPSEEK_BASE_URL": "deepseek_asr",
    "DeepSeekASRProcessor": "deepseek_asr",
    "LLMProcessor": "llm",
    "make_notes_processor": "llm",
    "make_qa_processor": "llm",
    "make_secretary_processor": "llm",
    "MockASRProcessor": "mock_asr",
    "QwenASRProcessor": "qwen_asr",
    "ClauseSplitter": "tts",
    "MockTTSBackend": "tts",
    "OpenAICompatTTSBackend": "tts",
    "TTSBackend": "tts",
    "TTSProcessor": "tts",
    "speak_stream": "tts",
    "DEFAULT_XFYUN_ASR_URL": "xfyun_asr",
    "XfyunASRProcessor": "xfyun_asr",
    "build_xfyun_ws_url": "xfyun_asr",
    "parse_xfyun_result": "xfyun_asr",
}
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
    "QwenASRProcessor",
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
    "speak_stream",
]


def __getattr__(name: str) -> Any:
    if name not in _MODULES:
        raise AttributeError(name)
    value = getattr(import_module(f".{_MODULES[name]}", __name__), name)
    globals()[name] = value
    return value
