"""Offline speaker regression with AISHELL-1 S0002.tar.gz through S0009.tar.gz.

From the repo root, run
uv run --frozen --extra speakers --with numpy python benchmarks/speakers.py <wav-dir>
No cloud API, audio capture, or automatic downloads of voices or models.
"""

import argparse
import io
import os
import random
import tarfile
import wave
from collections import Counter, defaultdict
from pathlib import Path

import numpy as np

from sidear.processors.speaker_turns import LocalSpeakerTurns

RATE = 16_000
FRAME = 320
UNRESOLVED = {"spk_unknown", "spk_overlap"}


def detector():
    models = Path(os.getenv("SIDEAR_SPEAKER_MODELS") or "~/.local/share/sidear/models").expanduser()
    return LocalSpeakerTurns(str(models / "embedding.onnx"), str(models / "segmentation.onnx"))


def recordings(path):
    with tarfile.open(path, "r:gz") as archive:
        for member in archive:
            if not member.isfile() or not member.name.endswith(".wav"):
                continue
            with wave.open(io.BytesIO(archive.extractfile(member).read())) as wav:
                assert (wav.getframerate(), wav.getnchannels(), wav.getsampwidth()) == (RATE, 1, 2)
                x = np.frombuffer(wav.readframes(wav.getnframes()), "<i2").astype(float)
            x = x[: len(x) // FRAME * FRAME]
            rms = np.mean(x.reshape(-1, FRAME) ** 2, axis=1) ** 0.5
            if max(rms) < 100:
                continue
            x *= 5800 / max(rms)
            voiced = np.where(rms * 5800 / max(rms) >= 350)[0]
            if len(voiced) >= 55:
                yield x[voiced[0] * FRAME : (voiced[-1] + 1) * FRAME]


def pcm(samples, limit=32000):
    return np.round(samples).clip(-limit, limit).astype("<i2").tobytes()


def session(folder, seed, ids):
    """Build 43 minutes of timestamped clips, including simultaneous tracks."""
    rng = random.Random(seed)
    decks = {s: list(recordings(folder / f"S{s:04}.tar.gz")) for s in ids}
    for deck in decks.values():
        rng.shuffle(deck)
    events = []
    for track, count, short_count, pair in [("sys", 364, 152, ids[:2]), ("mic", 193, 80, ids[2:])]:
        shorts = set(rng.sample(range(3, count), short_count))
        for i in range(count):
            lag = 0 if track == "sys" else rng.uniform(0.2, 1.2)
            start = round((i * 364 // count) * 2580 / 364 + lag, 2)
            voice = pair[i % 2 if i < 3 else i // 3 % 2]
            x = decks[voice].pop()
            if i in shorts:
                length = rng.randint(24, 65) * FRAME
                pos = rng.randint(0, max(0, (len(x) - length) // FRAME)) * FRAME
                x = x[pos : pos + length]
            else:
                x = x[: int(5.9 * RATE)]
            gain, noise = rng.uniform(0.45, 1.25), rng.uniform(18, 195)
            gen = np.random.default_rng(seed * 10000 + i + (0 if track == "sys" else count * 4))
            y = np.pad(x * gain, (0, 11200))  # 700 ms VAD tail
            events.append((start, track, voice, pcm(y + gen.normal(0, noise, len(y)))))
    return sorted(events)


def score_session(events):
    model = detector()
    counts = defaultdict(Counter)
    known = {}
    stats = Counter()
    for start, track, voice, audio in events:
        turns = model.split(audio, track, RATE)
        assert turns[0][0] == 0 and turns[-1][1] == len(audio) // 2
        assert all(a[1] == b[0] for a, b in zip(turns, turns[1:], strict=False))
        durations = Counter()
        for left, right, name in turns:
            durations[name] += right - left
            if name not in UNRESOLVED:
                counts[track][name] += 1
        name = durations.most_common(1)[0][0]
        if name in UNRESOLVED:
            outcome = name
        else:
            # Anchor each voice to its first distinct ID. Never relabel earlier errors.
            occupied = {v for (t, _), v in known.items() if t == track}
            if name not in occupied:
                known.setdefault((track, voice), name)
            if name == known.get((track, voice)):
                outcome = "correct"
            else:
                outcome = "merge" if name in occupied else "split"
        stats[outcome] += 1
        if len(audio) <= 4 * RATE:
            stats[f"short_{outcome}"] += 1
        if start > 1290:
            stats[f"late_{outcome}"] += 1
        stats["extra_fragments"] += len(turns) - 1
    print("Clips", dict(stats))
    for track, hist in counts.items():
        print(track, "IDs", len(hist), "singletons", sum(v == 1 for v in hist.values()))


def score_changes(events):
    """Sample reference voices at known midpoints of A/B/A and A+B mixtures."""
    model = detector()
    scores = Counter()

    def clip(pool, seconds):
        x = np.frombuffer(pool.pop(), "<i2").astype(float)[: round(seconds * RATE)]
        return x * 2300 / np.std(x)

    def at(turns, second):
        return next(label for a, b, label in turns if a <= round(second * RATE) < b)

    for track in ("sys", "mic"):
        pools = defaultdict(list)
        for _, name, voice, audio in events:
            if name == track and len(audio) >= 3.8 * RATE * 2:
                pools[voice].append(audio)
        a, b = pools.values()
        labels = [at(model.split(p.pop(), track, RATE), 1.5) for p in (a, b)]
        assert len(set(labels) - UNRESOLVED) == 2, "Expected distinct calibration voices"
        for _ in range(5):
            gap = np.zeros(1600)
            x = np.concatenate(
                [clip(a, 2.4), gap, clip(b, 2.4), gap, clip(a, 2.4), np.zeros(11200)]
            )
            turns = model.split(pcm(x, 32500), track, RATE)
            observed = [at(turns, t) for t in (1.2, 3.7, 6.2)]
            expected = [*labels, labels[0]]
            scores["exact_aba"] += observed == expected
            for real, found in zip(expected, observed, strict=True):
                if real == found:
                    scores["correct"] += 1
                elif found in UNRESOLVED:
                    scores["unresolved"] += 1
                else:
                    scores["merge" if found in labels else "split"] += 1
            mix = np.zeros(round(5.5 * RATE))
            mix[: 3 * RATE] = clip(a, 3)
            mix[28800:76800] += clip(b, 3)
            turns = model.split(pcm(mix, 32500), track, RATE)
            scores["overlap_center"] += at(turns, 2.4) == "spk_overlap"
            scores["outside_correct"] += at(turns, 0.85) == labels[0]
            scores["outside_correct"] += at(turns, 3.9) == labels[1]
    print("Changes", dict(scores))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    args = parser.parse_args()
    for seed, voices in [(42, range(2, 6)), (75, range(6, 10))]:
        print("Seed", seed)
        clips = session(args.folder, seed, voices)
        score_session(clips)
        score_changes(clips)
