# Running the YSB ext-delay experiments

From a fresh machine to the latency, drop, CPU and RAM numbers for every watermark config.
Tested on Ubuntu with Open MPI 4.1.6, CMake 3.28, Python 3.12.

## 1. Install system packages

```bash
sudo apt-get install build-essential cmake openmpi-bin libopenmpi-dev sysstat python3-venv git
```

`sysstat` provides `pidstat`, which `run.sh` uses to sample CPU and RAM.
`CMakeLists.txt` expects the MPI compiler at `/usr/bin/mpic++`; change `COMPILER_PATH` there if yours is elsewhere.

## 2. Clone both repositories side by side

```bash
mkdir ~/ext-delay && cd ~/ext-delay
git clone git@github.com:Sathvik21S21Rao/dataset-generator.git
git clone -b usecase-ysb-ext-delay git@github.com:Shreyas529/AIRV2.git
```

## 3. Generate the dataset

```bash
cd ~/ext-delay/dataset-generator
python3 -m venv .venv
.venv/bin/pip install numpy numba
.venv/bin/python main.py @configs/ysb_slow25.args --out=../AIRV2/data/ysb.bin
```

This takes about 20 seconds and writes into `AIRV2/data/`:

| File | Content |
|---|---|
| `ysb.bin` | all 6,000,000 events (300 s at 20,000 events/s), ~860 MB |
| `ysb.part0.bin` .. `ysb.part3.bin` | the same events split by `ad_id` into 4 parts, one per MPI rank |
| `ysb.mapping.txt` | ad to campaign mapping |

Each record is 144 bytes: event time, event type, ad id, user/page/IP, processing time.
Delays follow a two-regime Markov model: a fast regime (~250 ms) and a slow regime (up to 5000 ms) that holds about 26.7% of the events.
The seed is fixed, so every machine gets byte-identical files (`md5sum ysb.part0.bin` = `e6b61dc6884abfad215cf47ef95a56e5`).

`ysb.bin` itself is not read by the experiments; delete it to save space if needed.

## 4. Build AIR

```bash
cd ~/ext-delay/AIRV2
mkdir -p build && cd build
cmake -DCMAKE_BUILD_TYPE=Release ..
make -j"$(nproc)"
```

The binary is `build/AIR`.

## 5. Run one experiment

From `AIRV2/`:

```bash
scripts/tagging/run.sh src/configuration/boo_1000.env
```

`run.sh ENV_FILE [NP=4] [USE_CASE=YSB-ext-delay]`:

1. runs `mpirun -np NP ./AIR USE_CASE ENV_FILE` inside `build/`, console output to `build/<OUT_DIR>/run.log`
2. samples CPU and RAM of every rank once per second with `pidstat` into `build/<OUT_DIR>/pidstat.txt`
3. prints the collector's `AVG LATENCY` line and the summary line

Each run replays 300 s of processing time, so it takes about 5 min 15 s.
The run ends with an `MPI_ABORT ... errorcode 0` message; that is the normal end of a run, not an error.
Run one experiment at a time: `run.sh` finds the AIR processes by name, so overlapping runs mix their CPU and RAM numbers.

Use `NP=4`: the configs read `ysb.part{rank}.bin`, and there are 4 part files.

## 6. All configs

| Config | Watermark | Setting |
|---|---|---|
| `boo_1000.env` | bounded out-of-orderness | `B_MS=1000` |
| `boo_2000.env` | bounded out-of-orderness | `B_MS=2000` |
| `boo_5000.env` | bounded out-of-orderness | `B_MS=5000` |
| `adwin_L1_d1.env` | ADWIN | `ADWIN_L=1`, `ADWIN_DDELTA=1` |
| `adwin_L0.5_d1.env` | ADWIN | `ADWIN_L=0.5`, `ADWIN_DDELTA=1` |
| `adwin_L0.1_d1.env` | ADWIN | `ADWIN_L=0.1`, `ADWIN_DDELTA=1` |
| `adwin_L0.01_d1.env` | ADWIN | `ADWIN_L=0.01`, `ADWIN_DDELTA=1` |

Run them all, one after another (about 37 minutes):

```bash
for c in src/configuration/*.env; do scripts/tagging/run.sh "$c"; done
```

All configs use 10 s tumbling windows, `RELEASE=apt` and `DEBUG=1`.
`DEBUG=1` is required: the drop counts and per-window latencies come from the debug files.
Data paths are relative to `build/` (`../data/...`), so the configs work on any machine as long as AIR is started from `build/`.

## 7. Read the results

Summarize any finished runs again at any time:

```bash
cd build
python3 ../scripts/tagging/summary.py Data_boo_1000 Data_adwin_L1_d1
```

One line per run:

| Field | Meaning |
|---|---|
| `avg_latency_ms` | mean over windows of (release time − processing time of the window's last event); empty windows and the last window are excluded |
| `drops` | events the connectors dropped, all ranks |
| `closed` | dropped because their window was already closed (late) |
| `outside` | dropped because their event time is outside `START_MS`..`LAST_EVENT_MS` |
| `cpu_avg_pct_per_rank` | mean CPU % of a rank process (100 = one core) |
| `cpu_max_pct` | highest 1-second CPU % of any rank |
| `rss_peak_mb` | highest RSS of any rank |

CPU and RAM are per rank process: every rank runs all operators, so the connector cannot be measured alone without code changes.

Files in `build/<OUT_DIR>/`:

| File | Content |
|---|---|
| `results.tsv` | window, campaign, event kind, count, max event time |
| `releases.tsv` | one row per released window, with its latency |
| `dropped_<rank>.tsv` | one row per dropped event |
| `closes_<rank>.tsv` | when each rank closed each window, with the watermark |
| `run.log` | console output |
| `pidstat.txt` | CPU and RAM samples |

## 8. Expected results

On this dataset, with 4 ranks:

| Config | avg_latency_ms | drops |
|---|---|---|
| boo_1000 | 4 | 448,099 |
| boo_2000 | 23 | 278,475 |
| boo_5000 | 1,007 | 0 |
| adwin_L1_d1 | 201 | 203,178 |
| adwin_L0.5_d1 | 1,124 | 1 |
| adwin_L0.1_d1 | 1,149 | 0 |
| adwin_L0.01_d1 | 6,822 | 0 |

BOO drop counts are deterministic: they depend only on the data and the bound.
Latencies and ADWIN drops can differ slightly between runs and machines.
CPU is about 103–105% per rank and RSS about 28 MB for every config.
