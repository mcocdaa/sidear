"""Sidear Processor plugins (ASR, etc.)."""

from sidear.processors.deepseek_asr import (
    DEFAULT_ASR_PATH,
    DEFAULT_DEEPSEEK_BASE_URL,
    DeepSeekASRProcessor,
    pcm16_rms,
)
from sidear.processors.mock_asr import MockASRProcessor

__all__ = [
    "DEFAULT_ASR_PATH",
    "DEFAULT_DEEPSEEK_BASE_URL",
    "DeepSeekASRProcessor",
    "MockASRProcessor",
    "pcm16_rms",
]
