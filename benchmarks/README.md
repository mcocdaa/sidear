# Local speaker regression

Put `S0002.tar.gz` through `S0009.tar.gz` from [AISHELL-1](https://huggingface.co/datasets/AISHELL/AISHELL-1/tree/main/data_aishell/wav) in a local directory outside the repository. Use the two [speaker models](../README.md#2-run-sidear) configured for Sidear. From the repository root run

```bash
uv run --frozen --extra speakers --with numpy python benchmarks/speakers.py /path/to/wav
```

The script processes two independent 43-minute timelines as fast as the CPU allows. Each uses four Mandarin voices, two per track, 364 system clips and 193 microphone clips. Short clips are cropped speech with a 700 ms silence tail. Gain and noise vary. The tracks can talk at the same time. Local segmentation and voice matching run once per clip in chronological order. Capture, echo cancellation, cloud recognition and real-time queueing are outside this test.

## Results against 5689c1c

For each clip, score the label covering the most audio. Each reference voice is anchored to its first distinct ID on that track. A new extra ID counts as a split. The other speaker's ID counts as a merge. Unknown and overlap labels count separately. ID counts use all returned fragments. Every split must preserve the entire sample range.

| Metric | Before | After |
| --- | ---: | ---: |
| System / mic IDs, seed 42 | 31 / 23 | 2 / 2 |
| System / mic IDs, seed 75 | 18 / 10 | 2 / 2 |
| IDs used once across the four tracks | 72 | 0 |
| Correct clips out of 1,114 | 917 | 1,066 |
| Correct clips of at most two seconds out of 464 | 287 | 420 |
| Split / merge | 76 / 0 | 0 / 0 |
| Unknown / overlap on single-voice clips | 56 / 65 | 35 / 13 |
| Extra fragments beyond one per clip | 170 | 76 |

## Changes within a clip

Each trial alternates A, B, A with 100 ms gaps. A separate mixture overlays two voices for 1.2 seconds. These tests score the midpoint of each turn or overlap, so a correct score does not imply sample-accurate boundaries.

| Metric | Before | After |
| --- | ---: | ---: |
| Correct on all three turns out of 20 trials | 7 | 16 |
| Correct / split / merge / unresolved out of 60 turns | 38 / 14 / 6 / 2 | 56 / 0 / 2 / 2 |
| Overlap at the midpoint out of 20 mixtures | 16 | 18 |
| Correct speaker outside the mixture out of 40 turns | 21 | 29 |

These are diagnostic results on public read speech. Short natural acknowledgments, similar voices in a room and device changes still need live testing.
