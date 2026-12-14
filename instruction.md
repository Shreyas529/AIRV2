# Running the YSB ext-delay experiments

## 1. Install system packages

```bash
sudo apt-get install build-essential cmake openmpi-bin libopenmpi-dev sysstat python3-venv git
```

`sysstat` provides `pidstat`, which `run.sh` uses to sample CPU and RAM.
`CMakeLists.txt` expects the MPI compiler at `/usr/bin/mpic++`; change `COMPILER_PATH` there if yours is elsewhere.

## 2. Clone both repositories side by side

```bash
git clone git@github.com:Sathvik21S21Rao/dataset-generator.git
git clone -b usecase-ysb-ext-delay git@github.com:Shreyas529/AIRV2.git
```

## 3. Generate a dataset

```bash
cd dataset-generator
python3 -m venv .venv
.venv/bin/pip install numpy numba
.venv/bin/python main.py @configs/ysb_slow25.args --out=../AIRV2/data/ysb.bin
```

Any args file in `configs/` works; `--out` overrides its output path. The generator writes into `AIRV2/data/`:

| File | Content |
|---|---|
| `ysb.bin` | all events |
| `ysb.part0.bin` .. `ysb.partN-1.bin` | the events split into `--split` parts, one per MPI rank |
| `ysb.mapping.txt` | ad to campaign mapping |

The `--split` value of the args file is the number of MPI ranks to run with.

## 4. Build AIR

```bash
cd ../AIRV2
mkdir -p build && cd build
cmake -DCMAKE_BUILD_TYPE=Release ..
make -j"$(nproc)"
cd ..
```

## 5. Run one experiment

From `AIRV2/`:

```bash
scripts/tagging/run.sh src/configuration/boo_1000.env
```

`run.sh ENV_FILE [NP=4] [USE_CASE=YSB-ext-delay]`:

1. runs `mpirun -np NP ./AIR USE_CASE ENV_FILE` inside `build/`, with console output in `build/<OUT_DIR>/run.log`
2. samples CPU and RAM of every rank once per second with `pidstat` into `build/<OUT_DIR>/pidstat.txt`
3. prints the collector's `AVG LATENCY` line and the summary line

`NP` must equal the number of part files. `USE_CASE` is `YSB-ext-delay`, `YSB-ext-delay-serialized`, the YSB* pair `YSBM-ext-delay` and `YSBM-ext-delay-serialized`, or the multi-query pairs `YSBMQ-ext-delay` / `YSBMQ-ext-delay-serialized` (same predicate, one window size per query) and `YSBMQP-ext-delay` / `YSBMQP-ext-delay-serialized` (one predicate per query, same window size).
A run lasts as long as the processing time span of the data (300 s of data takes about 5 minutes) and prints nothing until it ends.
It ends with an `MPI_ABORT ... errorcode 0` message; that is the normal end of a run.
Run one experiment at a time: `run.sh` finds the AIR processes by name.

## 6. Run all configs

From `AIRV2/`:

```bash
for c in src/configuration/*.env; do scripts/tagging/run.sh "$c"; done
```

## 7. Configuration files

Configs live in `src/configuration/`. Data paths are relative to `build/`, where AIR is started.
To add a config, copy an existing one and change these keys:

| Key | Meaning |
|---|---|
| `DATA_FILE` | input; `{rank}` is replaced by the MPI rank |
| `MAPPING_FILE` | ad to campaign mapping |
| `OUT_DIR` | output folder inside `build/`; give every config its own |
| `START_MS`, `LAST_EVENT_MS` | event time range; must match the generator's `--start` and `--start + --seconds * 1000 - 1` |
| `WINDOW_MS` | tumbling window size |
| `QUERY_WINDOWS_MS` | `YSBMQ-ext-delay*` only: comma-separated window sizes, one query each, e.g. `10000,20000` (at most 16) |
| `QUERY_PREDICATES` | `YSBMQP-ext-delay*` only: comma-separated event types, one query each, e.g. `click,view` (at most 8) |
| `RELEASE` | `apt` (each window when complete) or `ordered` (in window order) |
| `WATERMARK` | `boo` or `adwin` |
| `B_MS` | BOO bound (only with `WATERMARK=boo`) |
| `ADWIN_L`, `ADWIN_DDELTA`, `ADWIN_WARMUP`, `ADWIN_BUCKETS`, `ADWIN_INPUT` | ADWIN settings (only with `WATERMARK=adwin`) |
| `TAU_MS`, `P_MS` | idle timeout and period of the periodic watermark update |
| `READ_BATCH`, `BATCH_SIZE` | records read at once; records per MPI message |
| `DEBUG` | must be `1` for `summary.py`: drops and per-window latencies come from the debug files |

`DATA_FILE`, `START_MS` and `LAST_EVENT_MS` are required; other keys left out take the defaults in `src/ysb_ext_delay/Config.cpp`.

## 8. Summarize runs

From `AIRV2/`, for any finished runs (each name is a config's `OUT_DIR`):

```bash
cd build
python3 ../scripts/tagging/summary.py Data_boo_1000
```

One line per run:

| Field | Meaning |
|---|---|
| `avg_latency_ms` | mean over windows of (release time − processing time of the window's last event); empty windows and the last window (of each query) are excluded |
| `avg_latency_qN_ms` | with `YSBMQ-ext-delay*`: the same mean for query N alone |
| `drops` | events the connectors dropped, all ranks |
| `closed` | dropped because their window was already closed |
| `outside` | dropped because their event time is outside `START_MS`..`LAST_EVENT_MS` |
| `cpu_avg_pct_per_rank` | mean CPU % of a rank process (100 = one core) |
| `cpu_max_pct` | highest 1-second CPU % of any rank |
| `rss_peak_mb` | highest RSS of any rank |

Files in `build/<OUT_DIR>/`:

| File | Content |
|---|---|
| `results.tsv` | window, campaign, event kind, count, max event time; for `YSBM-ext-delay*`: window, campaign, clicks, views, click/view ratio, max event time; for `YSBMQ-ext-delay*`: query (1-based), window, campaign, kind, count, max event time (kind = query number for `YSBMQP-ext-delay*`) |
| `releases.tsv` | one row per released window, with its latency |
| `dropped_<rank>.tsv` | one row per dropped event |
| `closes_<rank>.tsv` | when each rank closed each window, with the watermark |
| `run.log` | console output |
| `pidstat.txt` | CPU and RAM samples |
