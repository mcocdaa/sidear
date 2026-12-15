"""Local speaker segmentation and session-local voice matching for ambient audio."""

from __future__ import annotations

import array
import math
import sys
from importlib import import_module
from pathlib import Path

from sidear.core.audio_buffer import resample_pcm16_mono

# Unit-vector cosine scores. Short clips carry less speaker evidence; a clear
# lead over a *second* enrolled voice can corroborate a weak absolute match.
_PROFILE_MATCH = 0.60
_CAUTIOUS_MATCH = 0.50
_RELATIVE_MATCH = 0.40
_CLEAR_LEAD = 0.18
_AMBIGUITY_MARGIN = 0.04
_NOVEL_VOICE = 0.35
_MIN_VOICE_SECONDS = 0.7
_ENROLL_SECONDS = 1.6
_PENDING_TURNS = 4
_MIN_OVERLAP_SECONDS = 0.35
_SCAN_DISTANCE = 0.43
_CHANGE_DISTANCE = 0.45


def _rank_voices(
    vector: tuple[float, ...], profiles: list[tuple[float, ...]]
) -> list[tuple[float, int]]:
    return sorted(
        ((math.sumprod(vector, p) / math.hypot(*p), i) for i, p in enumerate(profiles)),
        reverse=True,
    )


class LocalSpeakerTurns:
    """Split mono PCM16LE into contiguous (start sample, end sample, speaker) intervals.

    Keep one instance per session. Calls that update its voice profiles must be ordered.
    Speaker IDs are local to a track. Simultaneous and unidentified voices stay explicit.
    """

    def __init__(self, embedding_model: str, segmentation_model: str) -> None:
        for path in (embedding_model, segmentation_model):
            if not Path(path).is_file():
                raise ValueError(f"Speaker model file does not exist: {path}")
        try:
            sherpa = import_module("sherpa_onnx")
        except ImportError as exc:
            raise RuntimeError(
                "Install and run with the speakers extra (uv sync --extra speakers)"
            ) from exc

        embedding = sherpa.SpeakerEmbeddingExtractorConfig(model=embedding_model)
        config = sherpa.OfflineSpeakerDiarizationConfig(
            segmentation=sherpa.OfflineSpeakerSegmentationModelConfig(
                pyannote=sherpa.OfflineSpeakerSegmentationPyannoteModelConfig(
                    model=segmentation_model, window_shift_ratio=0.5
                )
            ),
            embedding=embedding,
            clustering=sherpa.FastClusteringConfig(num_clusters=-1, threshold=0.5),
            min_duration_on=0.15,
            min_duration_off=0.10,
        )
        if not config.validate():
            raise ValueError("Invalid speaker segmentation or embedding model configuration")
        self._diarizer = sherpa.OfflineSpeakerDiarization(config)
        self._extractor = sherpa.SpeakerEmbeddingExtractor(embedding)
        self._profiles: dict[str, list[tuple[float, ...]]] = {}
        # At most one tentative voice per track. No audio or public speaker ID.
        self._pending: dict[str, tuple[tuple[float, ...], int]] = {}

    def split(self, pcm: bytes, track: str, sample_rate: int) -> list[tuple[int, int, str]]:
        if sample_rate <= 0 or len(pcm) % 2:
            raise ValueError("Expected mono PCM16LE samples and a positive sample rate")
        size = len(pcm) // 2
        if not size:
            return []
        if size <= 9 * sample_rate:
            return self._split_window(pcm, track, sample_rate)

        # Longer native diarization calls hold the Python GIL even in a worker thread.
        # Balance the windows so the last few syllables never form a tiny extra clip.
        count = math.ceil(size / (5 * sample_rate))
        turns: list[tuple[int, int, str]] = []
        for i in range(count):
            left, right = size * i // count, size * (i + 1) // count
            window = self._split_window(pcm[2 * left : 2 * right], track, sample_rate)
            for a, b, speaker in window:
                if turns and turns[-1][2] == speaker:
                    turns[-1] = (turns[-1][0], left + b, speaker)
                else:
                    turns.append((left + a, left + b, speaker))
        return turns

    def _split_window(self, pcm: bytes, track: str, sample_rate: int) -> list[tuple[int, int, str]]:
        size = len(pcm) // 2
        model_rate = self._diarizer.sample_rate
        if sample_rate != model_rate:
            pcm = resample_pcm16_mono(pcm, sample_rate, model_rate)
        integers = array.array("h")
        integers.frombytes(pcm)
        if sys.byteorder != "little":
            integers.byteswap()
        audio = array.array("f", (sample / 32768.0 for sample in integers))
        intervals = []
        # RMS gating starts a clip right on the first phoneme. Give segmentation
        # a quiet lead-in to reduce false overlap there. Neither the embedding
        # nor the audio sent to ASR includes this padding.
        padding = model_rate // 2
        padded = array.array("f", [0]) * padding + audio
        for turn in self._diarizer.process(padded).sort_by_start_time():
            start = max(0, round(turn.start * model_rate) - padding)
            end = min(len(audio), round(turn.end * model_rate) - padding)
            if end > start:
                intervals.append((start, end, turn.speaker))

        # A single local label may cover A → B → A separated by tiny pauses.
        # Scan the whole span once, then count only voiced samples for matching.
        single_label = len({label for _, _, label in intervals}) == 1
        if single_label:
            last = max(end for _, end, _ in intervals)
            spans = self._refine_single(audio, intervals[0][0], last, model_rate)
            intervals = [
                (max(left, start), min(right, end), label)
                for label, (left, right) in enumerate(spans)
                for start, end, _ in intervals
                if left < end and start < right
            ]
        bounds = sorted({edge for start, end, _ in intervals for edge in (start, end)})
        clean: dict[int, array.array] = {}
        slices: list[tuple[int, int, frozenset[int]]] = []
        next_label = max((label for _, _, label in intervals), default=-1) + 1
        for start, end in zip(bounds, bounds[1:], strict=False):
            active = frozenset(label for left, right, label in intervals if left <= start < right)
            if not active:
                continue
            if len(active) > 1:
                slices.append((start, end, active))
                continue
            speaker = next(iter(active))
            parts = (
                [(start, end)]
                if single_label
                else self._refine_single(audio, start, end, model_rate)
            )
            for left, right in parts:
                label = speaker if left == start else next_label
                if left != start:
                    next_label += 1
                clean.setdefault(label, array.array("f")).extend(audio[left:right])
                slices.append((left, right, frozenset((label,))))

        if not slices:
            return [(0, size, self._short_reply(audio, track, model_rate))]
        concurrent = [
            active
            for start, end, active in slices
            if len(active) > 1 and end - start >= model_rate * _MIN_OVERLAP_SECONDS
        ]
        labels = self._match_track(clean, track, model_rate, concurrent)
        turns: list[tuple[int, int, str]] = []
        for start, end, active in slices:
            if len(active) > 1:
                if end - start < model_rate * _MIN_OVERLAP_SECONDS:
                    # A brief overlap at a boundary cannot support a separate transcription.
                    # Leave its PCM between its neighbors; the midpoint rule below divides it.
                    continue
                speaker = "spk_overlap"
            else:
                speaker = labels.get(next(iter(active)), "spk_unknown")
            start = min(size, round(start * sample_rate / model_rate))
            end = min(size, round(end * sample_rate / model_rate))
            if start >= end:
                continue
            if turns:
                prev_start, prev_end, previous = turns[-1]
                if previous == speaker:
                    turns[-1] = (prev_start, end, speaker)
                    continue
                # Split an unvoiced gap once; never delete PCM at a turn boundary.
                start = (prev_end + start) // 2
                turns[-1] = (prev_start, start, previous)
            turns.append((start if turns else 0, end, speaker))
        if not turns:
            return [(0, size, "spk_unknown")]
        if len(turns) == 1 and turns[0][2] == "spk_unknown" and len(intervals) == 1:
            # Segmentation often trims a short answer below the embedding minimum.
            return [(0, size, self._short_reply(audio, track, model_rate))]
        start, _, speaker = turns[-1]
        turns[-1] = (start, size, speaker)
        return turns

    def _short_reply(self, audio: array.array, track: str, rate: int) -> str:
        """A missed or clipped short turn can corroborate an existing voice, never teach it."""
        profiles = self._profiles.get(track)
        if not profiles or len(audio) > 2 * rate:
            return "spk_unknown"
        vector = self._embedding(audio, rate)
        if not vector:
            return "spk_unknown"
        scores = _rank_voices(vector, profiles)
        best, index = scores[0]
        if len(scores) == 1:
            confident = best >= _PROFILE_MATCH
        else:
            confident = best >= _CAUTIOUS_MATCH and best - scores[1][0] >= _CLEAR_LEAD
        return f"spk_{index + 1}" if confident else "spk_unknown"

    def _embedding(self, samples: array.array, rate: int) -> tuple[float, ...]:
        if len(samples) < rate * 0.4:
            return ()
        stream = self._extractor.create_stream()
        stream.accept_waveform(sample_rate=rate, waveform=samples)
        stream.input_finished()
        if not self._extractor.is_ready(stream):
            return ()
        raw = self._extractor.compute(stream)
        norm = math.hypot(*raw)
        return tuple(x / norm for x in raw) if math.isfinite(norm) and norm > 0 else ()

    def _refine_single(
        self, audio: array.array, start: int, end: int, rate: int
    ) -> list[tuple[int, int]]:
        """Look for sustained voice changes within one local segmentation label."""
        if end - start < rate * 5:
            return [(start, end)]
        width = 2 * rate
        windows = {
            left: self._embedding(audio[left : left + width], rate)
            for left in range(start, end - width + 1, rate)
        }

        def distance_at(cut: int) -> float:
            for left in (cut - width, cut):
                if left not in windows:
                    windows[left] = self._embedding(audio[left : left + width], rate)
            before, after = windows[cut - width], windows[cut]
            return 1 - math.sumprod(before, after) if before and after else 0.0

        cuts = []
        centers = {*range(start + width, end - width + 1, rate), end - width}
        candidates = [(distance_at(t), t) for t in centers]
        for distance, t in sorted(candidates, reverse=True):
            if distance < _SCAN_DISTANCE:
                break
            if any(abs(t - old) < width for old in cuts):
                continue
            nearby = [
                v for v in (t - rate // 2, t, t + rate // 2) if start + width <= v <= end - width
            ]
            score, boundary = max((distance_at(v), v) for v in nearby)
            if score >= _CHANGE_DISTANCE and all(abs(boundary - old) >= width for old in cuts):
                cuts.append(boundary)
        edges = [start, *sorted(cuts), end]
        return list(zip(edges, edges[1:], strict=False))

    def _match_track(
        self,
        clean: dict[int, array.array],
        track: str,
        sample_rate: int,
        concurrent: list[frozenset[int]],
    ) -> dict[int, str]:
        profiles = self._profiles.setdefault(track, [])
        pending, remaining = self._pending.pop(track, ((), 0))
        if remaining > 1:
            self._pending[track] = pending, remaining - 1
        vectors = {k: self._embedding(samples, sample_rate) for k, samples in clean.items()}
        groups: dict[int, list[int]] = {}
        for key in sorted(clean, key=lambda k: -len(clean[k])):
            vec = vectors[key]
            if not vec:
                continue
            # Brief local slots can be phonetic changes in one voice. Require stronger
            # evidence to split short fragments than to merge two full turns.
            minimum = 0.25 if len(clean[key]) < 2 * sample_rate else 0.66
            score, target = max(
                (
                    (math.sumprod(vec, vectors[k]), k)
                    for k, members in groups.items()
                    if not any(
                        key in active and active.intersection(members) for active in concurrent
                    )
                ),
                default=(-1.0, key),
            )
            if score < minimum:
                target = key
            groups.setdefault(target, []).append(key)

        names = dict.fromkeys(clean, "spk_unknown")
        proposals = []
        new = []
        seconds = {
            k: sum(len(clean[m]) for m in members) / sample_rate for k, members in groups.items()
        }
        first_seen = {key: i for i, key in enumerate(clean)}
        for key, members in groups.items():
            if len(members) > 1:
                speech = array.array("f")
                for member in members:
                    speech.extend(clean[member])
                vectors[key] = self._embedding(speech, sample_rate)
            vector = vectors[key]
            if not vector:
                continue
            scores = _rank_voices(vector, profiles)
            best = scores[0][0] if scores else -1.0
            lead = best - scores[1][0] if len(scores) > 1 else 0.0
            # With just one reference a long, distinct reply cannot use a
            # runner-up score. Reserve the wider uncertainty band for short
            # replies and for tracks with competing enrolled voices.
            novel_below = (
                _RELATIVE_MATCH if len(scores) == 1 and seconds[key] >= 2 else _NOVEL_VOICE
            )
            if best >= novel_below:
                # Uncertain matches do not imply a new person.
                if len(scores) > 1 and lead < _AMBIGUITY_MARGIN:
                    continue
                minimum = _CAUTIOUS_MATCH if len(scores) == 1 else _PROFILE_MATCH
                # A large lead over an unrelated voice alone cannot identify a short reply.
                relative = _CAUTIOUS_MATCH if seconds[key] < _ENROLL_SECONDS else _RELATIVE_MATCH
                if best >= minimum or (best >= relative and lead >= _CLEAR_LEAD):
                    proposals.append((best, key, scores[0][1]))
                continue
            if seconds[key] < _MIN_VOICE_SECONDS:
                continue
            # Beyond the first voice, a lone short reply needs confirmation
            # from another utterance. Two fragments in this call cannot confirm each other.
            confirmed = pending and math.sumprod(pending, vector) >= _PROFILE_MATCH
            if profiles and seconds[key] < _ENROLL_SECONDS and not confirmed:
                self._pending[track] = vector, _PENDING_TURNS
                continue
            new.append(key)
            self._pending.pop(track, None)
            pending = ()

        assigned: dict[int, int] = {}
        for score, key, index in sorted(proposals, reverse=True):
            # Two temporally separate hypotheses can describe one enrolled voice.
            # A simultaneous pair provides positive evidence for different speakers.
            clashes = any(
                index == previous_index
                and any(
                    bool(active.intersection(groups[key]))
                    and bool(active.intersection(groups[previous]))
                    for active in concurrent
                )
                for previous, previous_index in assigned.items()
            )
            if clashes:
                continue
            assigned[key] = index
            if score >= _PROFILE_MATCH and seconds[key] >= _ENROLL_SECONDS:
                profiles[index] = tuple(
                    a + b for a, b in zip(profiles[index], vectors[key], strict=True)
                )
        for key in sorted(new, key=lambda k: min(first_seen[m] for m in groups[k])):
            assigned[key] = len(profiles)
            profiles.append(vectors[key])
        for key, index in assigned.items():
            for member in groups[key]:
                names[member] = f"spk_{index + 1}"
        return names
