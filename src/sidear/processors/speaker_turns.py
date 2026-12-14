"""Local speaker segmentation and session-local voice matching for ambient audio."""

from __future__ import annotations

import array
import math
import sys
from importlib import import_module
from pathlib import Path

# Unit-vector cosine scores. Short clips carry less speaker evidence; a clear
# lead over a *second* enrolled voice can corroborate a weak absolute match.
_PROFILE_MATCH = 0.60
_RELATIVE_MATCH = 0.45
_CLEAR_LEAD = 0.18
_AMBIGUITY_MARGIN = 0.04
_MIN_OVERLAP_SECONDS = 0.35
_SCAN_DISTANCE = 0.43
_CHANGE_DISTANCE = 0.45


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

    def split(self, pcm: bytes, track: str, sample_rate: int) -> list[tuple[int, int, str]]:
        if sample_rate <= 0 or len(pcm) % 2:
            raise ValueError("Expected mono PCM16LE samples and a positive sample rate")
        size = len(pcm) // 2
        if not size:
            return []
        model_rate = self._diarizer.sample_rate
        if sample_rate != model_rate:
            from sidear.processors.xfyun_asr import resample_pcm16_mono

            pcm = resample_pcm16_mono(pcm, sample_rate, model_rate)
        integers = array.array("h")
        integers.frombytes(pcm)
        if sys.byteorder != "little":
            integers.byteswap()
        audio = array.array("f", (sample / 32768.0 for sample in integers))
        intervals = []
        for turn in self._diarizer.process(audio).sort_by_start_time():
            start = max(0, round(turn.start * model_rate))
            end = min(len(audio), round(turn.end * model_rate))
            if end > start:
                intervals.append((start, end, turn.speaker))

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
            for left, right in self._refine_single(audio, start, end, model_rate):
                label = speaker if left == start else next_label
                if left != start:
                    next_label += 1
                clean.setdefault(label, array.array("f")).extend(audio[left:right])
                slices.append((left, right, frozenset((label,))))

        if not slices:
            return [(0, size, "spk_unknown")]
        concurrent = [
            active
            for start, end, active in slices
            if len(active) > 1 and end - start >= model_rate * _MIN_OVERLAP_SECONDS
        ]
        labels = self._match_track(clean, track, model_rate, concurrent)
        turns: list[tuple[int, int, str]] = []
        for start, end, active in slices:
            names = {labels.get(label, "spk_unknown") for label in active}
            if len(active) > 1 and (len(names) > 1 or "spk_unknown" in names):
                if end - start < model_rate * _MIN_OVERLAP_SECONDS:
                    # A brief overlap at a boundary cannot support a separate transcription.
                    # Leave its PCM between its neighbors; the midpoint rule below divides it.
                    continue
                speaker = "spk_overlap"
            else:
                speaker = next(iter(names))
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
        start, _, speaker = turns[-1]
        turns[-1] = (start, size, speaker)
        return turns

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
        """Look for sustained voice changes inside a long uninterrupted segmentation label."""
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
                ((math.sumprod(vec, vectors[k]), k) for k in groups), default=(-1.0, key)
            )
            if score < minimum:
                target = key
            groups.setdefault(target, []).append(key)

        names = dict.fromkeys(clean, "spk_unknown")
        proposals = []
        new = []
        lengths = {k: sum(len(clean[m]) for m in members) for k, members in groups.items()}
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
            scores = sorted(
                ((math.sumprod(vector, p) / math.hypot(*p), i) for i, p in enumerate(profiles)),
                reverse=True,
            )
            best = scores[0][0] if scores else -1.0
            lead = best - scores[1][0] if len(scores) > 1 else 0.0
            if best >= _PROFILE_MATCH or (best >= _RELATIVE_MATCH and lead >= _CLEAR_LEAD):
                if len(scores) == 1 or lead >= _AMBIGUITY_MARGIN:
                    proposals.append((best, key, scores[0][1]))
            elif lengths[key] >= sample_rate * 0.7:
                new.append(key)

        assigned: dict[int, int] = {}
        for _, key, index in sorted(proposals, reverse=True):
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
                if lengths[key] >= sample_rate * 0.7:
                    new.append(key)
                continue
            assigned[key] = index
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
