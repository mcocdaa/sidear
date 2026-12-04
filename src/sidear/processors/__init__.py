"""Sidear Processor plugins (ASR, MCP bridge, etc.)."""

from sidear.processors.deepseek_asr import (
    DEFAULT_ASR_PATH,
    DEFAULT_DEEPSEEK_BASE_URL,
    DeepSeekASRProcessor,
    pcm16_rms,
    pcm16_to_wav_bytes,
)
from sidear.processors.mcp_bridge import McpBridgeProcessor
from sidear.processors.mock_asr import MockASRProcessor

__all__ = [
    "DEFAULT_ASR_PATH",
    "DEFAULT_DEEPSEEK_BASE_URL",
    "DeepSeekASRProcessor",
    "McpBridgeProcessor",
    "MockASRProcessor",
    "pcm16_rms",
    "pcm16_to_wav_bytes",
]
