"""Deterministic interval and session matching tests; no models are downloaded."""

from __future__ import annotations

import struct
from types import SimpleNamespace

from sidear.processors.speaker_turns import LocalSpeakerTurns


class Segmentation:
    sample_rate = 16_000

    def __init__(self):
        self.rows = []

    def process(self, samples):
        assert not any(samples[: self.sample_rate // 2])
        rows = [segment(r.start + 0.5, r.end + 0.5, r.speaker) for r in self.rows]
        return SimpleNamespace(sort_by_start_time=lambda: rows)


class Embedding:
    def create_stream(self):
        return self

    def accept_waveform(self, sample_rate, waveform):
        self.samples = waveform

    def input_finished(self):
        pass

    def is_ready(self, stream):
        return True

    def compute(self, stream):
        return (1.0, 0.0) if sum(self.samples) > 0 else (0.0, 1.0)


def detector():
    obj = LocalSpeakerTurns.__new__(LocalSpeakerTurns)
    obj._diarizer = Segmentation()
    obj._extractor = Embedding()
    obj._profiles = {}
    obj._pending = {}
    return obj


def segment(start, end, label):
    return SimpleNamespace(start=start, end=end, speaker=label)


def test_original_sample_offsets_overlap_and_track_local_matching():
    obj = detector()
    rate = 48_000
    a = struct.pack("<h", 1000) * rate
    b = struct.pack("<h", -1000) * rate
    obj._diarizer.rows = [segment(0.1, 1.2, 7), segment(0.8, 1.9, 4)]
    assert obj.split(a + b, "sys", rate) == [
        (0, 38_400, "spk_1"),
        (38_400, 57_600, "spk_overlap"),
        (57_600, 96_000, "spk_2"),
    ]
    # The model may reuse any local label for an entirely different speaker.
    obj._diarizer.rows = [segment(0.08, 0.95, 7)]
    assert obj.split(b, "sys", rate) == [(0, rate, "spk_2")]
    assert obj.split(b, "mic", rate) == [(0, rate, "spk_1")]
    assert obj.split(a, "sys", rate) == [(0, rate, "spk_1")]


def test_unidentified_speech_preserves_pcm_and_does_not_enroll():
    obj = detector()
    pcm = struct.pack("<h", 1000) * 16_000
    assert obj.split(b"", "sys", 16_000) == []
    assert obj.split(pcm, "sys", 16_000) == [(0, 16_000, "spk_unknown")]
    obj._diarizer.rows = [segment(0.2, 0.35, 2), segment(0.6, 0.7, 5)]
    assert obj.split(pcm, "sys", 16_000) == [(0, 16_000, "spk_unknown")]
    assert not obj._profiles.get("sys")


def test_enrollment_uses_the_total_duration_of_matching_fragments():
    obj = detector()
    pcm = struct.pack("<h", 1000) * 16_000
    obj._diarizer.rows = [segment(0, 0.45, 2), segment(0.55, 1, 5)]
    assert obj.split(pcm, "sys", 16_000) == [(0, 16_000, "spk_1")]


def test_brief_boundary_overlap_does_not_cut_out_a_subword():
    obj = detector()
    rate = 16_000
    pcm = struct.pack("<h", 1000) * rate + struct.pack("<h", -1000) * rate
    obj._diarizer.rows = [segment(0, 1.1, 2), segment(0.9, 2, 0)]
    assert obj.split(pcm, "sys", rate) == [(0, rate, "spk_1"), (rate, 2 * rate, "spk_2")]


def test_acoustic_change_can_split_a_long_merged_model_label():
    obj = detector()
    rate = 16_000
    a = struct.pack("<h", 1000) * (3 * rate)
    b = struct.pack("<h", -1000) * (3 * rate)
    obj._diarizer.rows = [segment(0, 9, 0)]
    turns = obj.split(a + b + a, "sys", rate)
    assert [voice for _, _, voice in turns] == ["spk_1", "spk_2", "spk_1"]
    assert turns[0][0] == 0 and turns[-1][1] == 9 * rate
    assert turns[0][1] == turns[1][0] and turns[1][1] == turns[2][0]


def test_short_replies_need_independent_support_and_do_not_change_known_voices():
    obj = detector()
    rate = 16_000
    a = struct.pack("<h", 1000) * (rate * 2)
    b = struct.pack("<h", -1000) * rate
    obj._diarizer.rows = [segment(0, 2, 0)]
    assert obj.split(a, "mic", rate)[0][2] == "spk_1"
    obj._diarizer.rows = [segment(0, 1, 0)]
    assert obj.split(b, "mic", rate)[0][2] == "spk_unknown"
    assert len(obj._profiles["mic"]) == 1
    assert obj.split(b, "sys", rate)[0][2] == "spk_1"
    assert obj.split(a[: 2 * rate], "mic", rate)[0][2] == "spk_1"
    assert obj._profiles["mic"] == [(1.0, 0.0)]
    assert obj.split(b, "mic", rate)[0][2] == "spk_2"
    assert obj.split(a[: 2 * rate], "mic", rate)[0][2] == "spk_1"
    assert obj.split(b, "mic", rate)[0][2] == "spk_2"


def test_one_local_label_cannot_hide_a_change_across_pauses():
    obj = detector()
    rate = 16_000
    a = struct.pack("<h", 1000) * (rate * 3)
    b = struct.pack("<h", -1000) * (rate * 3)
    obj._diarizer.rows = [segment(0, 2.9, 7), segment(3.1, 5.9, 7), segment(6.1, 9, 7)]
    turns = obj.split(a + b + a, "mic", rate)
    assert [voice for _, _, voice in turns] == ["spk_1", "spk_2", "spk_1"]
    assert turns[0][1] == turns[1][0] and turns[1][1] == turns[2][0]


def test_short_outlier_expires_but_a_clear_long_turn_can_enroll_immediately():
    obj = detector()
    rate = 16_000
    a = struct.pack("<h", 1000) * rate
    b = struct.pack("<h", -1000) * rate
    obj._diarizer.rows = [segment(0, 1, 0)]
    assert obj.split(a, "sys", rate)[0][2] == "spk_1"
    assert obj.split(b, "sys", rate)[0][2] == "spk_unknown"
    for _ in range(4):
        assert obj.split(a, "sys", rate)[0][2] == "spk_1"
    assert obj.split(b, "sys", rate)[0][2] == "spk_unknown"
    obj._diarizer.rows = [segment(0, 2, 0)]
    assert obj.split(b * 2, "sys", rate) == [(0, rate * 2, "spk_2")]
    assert obj.split(a * 2, "sys", rate) == [(0, rate * 2, "spk_1")]
    assert not obj._pending


def test_weak_matches_are_not_training_data_and_ambiguous_clips_do_not_enroll():
    obj = detector()
    rate = 16_000
    pcm = struct.pack("<h", 1000) * rate
    obj._diarizer.rows = [segment(0, 1, 0)]
    obj._profiles["sys"] = [(1.0, 0.0, 0.0)]
    obj._extractor.compute = lambda _: (0.55, 0, (1 - 0.55**2) ** 0.5)
    assert obj.split(pcm, "sys", rate)[0][2] == "spk_1"
    obj._profiles["sys"].append((0.0, 1.0, 0.0))
    obj._extractor.compute = lambda _: (0.41, 0.4, (1 - 0.41**2 - 0.4**2) ** 0.5)
    for _ in range(5):
        assert obj.split(pcm, "sys", rate)[0][2] == "spk_unknown"
    assert obj._profiles["sys"] == [(1, 0, 0), (0, 1, 0)]


def test_concurrent_similar_voices_never_collapse_into_one_speaker():
    obj = detector()
    rate = 16_000
    pcm = struct.pack("<h", 1000) * (rate * 2)
    obj._profiles["sys"] = [(1.0, 0.0)]
    obj._diarizer.rows = [segment(0, 1.2, 0), segment(0.8, 2, 1)]
    turns = obj.split(pcm, "sys", rate)
    assert turns[1] == (12_800, 19_200, "spk_overlap")
    assert {turns[0][2], turns[2][2]} == {"spk_1", "spk_unknown"}
    assert len(obj._profiles["sys"]) == 1


def test_distinct_second_voice_needs_a_full_turn_in_the_uncertainty_band():
    obj = detector()
    rate = 16_000
    a = struct.pack("<h", 1000) * (rate * 3)
    obj._diarizer.rows = [segment(0, 3, 0)]
    assert obj.split(a, "mic", rate)[0][2] == "spk_1"
    obj._extractor.compute = lambda _: (0.37, (1 - 0.37**2) ** 0.5)
    assert obj.split(a[: 2 * rate], "mic", rate)[0][2] == "spk_unknown"
    assert obj.split(a, "mic", rate)[0][2] == "spk_2"
    obj._extractor.compute = lambda _: (1, 0)
    assert obj.split(a, "mic", rate)[0][2] == "spk_1"


def test_clipped_short_answers_only_match_strong_existing_voices():
    obj = detector()
    rate = 16000
    reply = struct.pack("<h", 1200) * (rate // 2)
    obj._profiles["sys"] = [(1.0, 0.0), (0.0, 1.0)]
    assert obj.split(reply, "mic", rate)[0][2] == "spk_unknown"
    assert obj.split(reply, "sys", rate)[0][2] == "spk_1"
    obj._diarizer.rows = [segment(0.09, 0.35, 3)]
    assert obj.split(reply, "sys", rate)[0][2] == "spk_1"
    assert obj.split(reply[:4000], "sys", rate)[0][2] == "spk_unknown"
    obj._extractor.compute = lambda _: (0.71, 0.70)
    assert obj.split(reply, "sys", rate)[0][2] == "spk_unknown"
    assert obj._profiles["sys"] == [(1.0, 0.0), (0.0, 1.0)]
    assert not obj._profiles.get("mic")


def test_long_turns_bound_native_work_and_preserve_samples_across_switches():
    obj = detector()
    sizes = []

    def window(pcm, track, rate):
        sizes.append(len(pcm) // 2)
        assert track == "sys"
        assert len(pcm) <= 5 * 2 * rate
        voice = "spk_2" if 4 <= len(sizes) <= 6 else "spk_1"
        return [(0, len(pcm) // 2, voice)]

    obj._split_window = window
    n = 47 * 16_000 + 19
    turns = obj.split(bytes(2 * n), "sys", 16_000)
    assert sum(sizes) == n and max(sizes) - min(sizes) <= 1
    assert turns == [
        (0, sum(sizes[:3]), "spk_1"),
        (sum(sizes[:3]), sum(sizes[:6]), "spk_2"),
        (sum(sizes[:6]), n, "spk_1"),
    ]


def test_large_relative_lead_is_not_enough_for_a_short_unfamiliar_voice():
    obj = detector()
    obj._diarizer.rows = [segment(0, 1, 0)]
    obj._profiles["mic"] = [(1.0, 0.0, 0.0), (0.0, 1.0, 0.0)]
    obj._extractor.compute = lambda _: (0.46, 0, (1 - 0.46**2) ** 0.5)
    assert obj.split(struct.pack("<h", 1000) * 16000, "mic", 16000)[0][2] == "spk_unknown"
    assert len(obj._profiles["mic"]) == 2
