# XDBC replication

This repository replicates XDBC, the data transfer system from [Fast and Scalable Data Transfer Across Data Systems](https://dl.acm.org/doi/10.1145/3725294) (SIGMOD 2025), in Go. The original artifact is written in C++. Our goal is to rebuild its transfer pipeline from the paper and check whether the result we chose holds: Fig. 9b, where XDBC copies a PostgreSQL table to CSV faster than PostgreSQL's built-in `postgres_fdw` and the JDBC-based `jdbc_fdw`.

The application copies a configured table from PostgreSQL 17 and writes it to either a PostgreSQL table or a CSV file. A persistent server reads the source; a persistent client writes the sink. Transfers run one at a time, with optional Snappy compression. The harness defaults to Snappy and the PostgreSQL sink.

To reproduce Fig. 9b, follow [Reproduce Fig. 9b](#reproduce-fig-9b).

## Original Codebases
**XDBC Server**: https://github.com/polydbms/xdbc-server

**XDBC Client**: https://github.com/polydbms/xdbc-client

**XDBC Postgres FDW**: https://github.com/polydbms/pg_xdbc_fdw

**XDBC Sigmod Availability and Reproducbility Initiaitive Artifact**: https://github.com/polydbms/xdbc-sigmod-ari/

## Report-to-Code Index
*NOTE: Given that our implementation is in Golang, whereas the original was done with C and C++, all of the files listed below are considered "new" files rather than modified*

*AI NOTE: Files that are produced with "substantial" AI support are denoted with an (AI) prefix at the start of the file name/path*

### Section 2.2: Our Implementation
#### (De-)Compression
- **internal/compression/compression.go**: Implements the key (de-)compression mechanisms, primarily with the assistance of Snappy library calls. Also maps compression IDs to actual compression codecs.

- **internal/compression/stage.go**: Assigns available threads to (de-)compression work, and those worker threads standby for inputs in a queue to perform related actions upon the contents of the provided buffers.

#### Network
- **internal/network/transport.go**: The "core" of our networking code. Provides means to initiate network handshakes and to allow clients/servers to send/receive over the network.

- **internal/network/header.go**: Defines the schema/format of an application-level header as part of our networking protocol, containing information about the payload and the message type.

#### Shared Memory Pools and Buffer Management
- **internal/pool/header.go**: Defines the schema/format of a logical buffer's header, which sits inside a shared memory pool and contains information about the payload and sequencing.

- **internal/pool/pool.go**: Provides a means to initialize a shared memory pool for a server/client, acquire and release buffers from/to the pool, and extract a logical buffer's contents from the shared memory pool (see report's "Buffer Management").

#### Inter-Stage Queues
- **internal/queue/queue.go**: Provides a means to initialize a queue for communications between two stages within a server/client, as well as a means to push/pop shared pool buffer IDs to/from the queue.

#### Data Source Readers
- **internal/source/reader.go**: The "core" of the Read stage, reading the actual Postgres table column values and writing those contents to buffers within the shared memory pool for future stages to process.

- **internal/source/columns.go**: Provides a translation from SQL column types to equivalent Golang representations.

#### Writers / Targets
- **internal/target/csv.go**: Implements the core CSV-specific writer mechanisms and its initialization method, taking intermediate contents from the buffers provided to it and writing them to a CSV file. Additional helper functions aim to ensure correct formatting in the produced file and to consume the pool's buffers provided via a queue.

- **internal/target/target.go**: Implements the core Postgres-specific writer mechanisms and its initialization method, taking intermediate contents from the buffers provided to it and writing them to a Postgres table. Additional helper functions are used to consume the pool's buffers provided via a queue.

#### Coordinator / Pipeline
- **(AI) internal/transfer/pipeline.go**: The "core" pipeline coordinator. Provides a means to initialize a new pipeline with all of its stages and potentially several workers per stage, while ensuring all network conections perform a handshake and that all workers terminate upon the transfer completing or failing.
- **internal/transfer/config.go**: Defines a pipeline configuration, including the minimum number of queues to avoid a deadlock (see report's "Deadlock Prevention"),  ensuring a positive number of workers per stage, and partitioning the source table into contiguous ranges (see report's "Parallel execution").

### Section 2.3: Implementation Differences
- **internal/format/row/scalar.go**: Provides helper functions to decode Postgres-specific type values into types compatible with Golang. Supports the "Data Representation"-related paragraphs.

### Section 4.1: Replication Results
- **(AI) cmd/harness/main.go**: The "core" of the evaluation harness that dispatches the necessary subcommands and handles timeouts to complete requested transfers.

- **(AI) cmd/harness/benchall.go**: Responsible for starting the actual transfers across all of the requested datasets, including the necessary XDBC clients/servers and downloading the necessary datasets.


## Try it in 5 minutes

Already have Docker (with Compose v2), Make and Git? Run:

```sh
git clone https://github.com/TheMonocledHamster/xdbc-replication.git
cd xdbc-replication
make e2e-all
```

This runs the complete pipeline on the small samples bundled with the repo, without downloading the full datasets, and checks every transferred row. It's [step 3](#3-run-the-correctness-check-about-5-minutes-no-download) below; see there for what a passing run looks like. No Docker yet? Start at [step 1](#1-install-docker-compose-v2-make-and-git).

## Datasets

Select a dataset with `DATASET`. The default is `iot`.

| Dataset | Table | Columns |
|---|---|---|
| `lineitem` | `lineitem_sf10` | 16 |
| `acs` | `ss13husallm` | 230 |
| `iot` | `iotm` | 85 |
| `icu` | `inputeventsm` | 26 |

Each has a checked-in 128-row real-data sample, a PostgreSQL schema, and a transfer configuration. Lineitem uses the PostgreSQL DDL's BIGINT, exact NUMERIC, and DATE types. See [dataset provenance and input formats](testdata/README.md).

## Reproduce Fig. 9b

Five steps, run in order.

- **Steps 1–3 (about 10 minutes, any laptop):** install, get the code, and run a correctness check on small built-in samples. Start here to see the project work.
- **Step 4 (a few hours, big machine):** the full benchmark. Needs 64 GB RAM and ~60 GB free disk: JDBC loads whole tables into memory, so with less RAM, XDBC and native still run but JDBC fails. We used one CloudLab xl170 node (Ubuntu 20.04, 64 GB).

### 1. Install Docker, Compose v2, Make and Git

- **Mac:** install [Docker Desktop](https://www.docker.com/products/docker-desktop/) (includes Compose) and start it. In Docker Desktop → Settings → Resources, set memory as high as it goes and disk to at least 60 GB. Then:
  ```sh
  xcode-select --install
  ```
- **Ubuntu:**
  ```sh
  sudo install -m 0755 -d /etc/apt/keyrings
  sudo curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
  echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/ubuntu $(. /etc/os-release && echo $VERSION_CODENAME) stable" | sudo tee /etc/apt/sources.list.d/docker.list
  sudo apt-get update
  sudo apt-get install -y docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin make git tmux
  sudo usermod -aG docker $USER
  ```
  Log out and back in so the `docker` group applies.

Check that both print a version:

```sh
docker compose version
make --version
```

### 2. Get the code

```sh
cd ~
git clone https://github.com/TheMonocledHamster/xdbc-replication.git
cd xdbc-replication
```

### 3. Run the correctness check (about 5 minutes, no download)

```sh
make e2e-all
```

This runs the full pipeline (server, client, both PostgreSQL databases) end to end on the 128-row sample of each dataset that ships with the repo, and verifies every transferred row against the source. It checks correctness only; it doesn't time anything.

It passed if `make` finishes without `make: *** ... Error`. Along the way you'll see:
- `verified <dataset>: 128 rows, ... SHA-256 ...` after each transfer.
- One `{"error": "... violates check constraint \"harness_reject\" ..."}` per dataset. **That's expected:** the check forces a sink failure on purpose, and the next transfer recovers.

### 4. Run the benchmark (a few hours)

The benchmark runs in Docker, so the commands are the same on every machine. Docker can't stop the machine from sleeping or an SSH connection from dropping, so first run the one line for your machine:

| Machine | Run first | Why |
|---|---|---|
| Remote over SSH (e.g. CloudLab) | `tmux` | keeps the run going if SSH drops |
| Mac | `caffeinate -i &` | keeps the Mac awake until you close the terminal |

Then:

```sh
cd ~/xdbc-replication
docker compose run --build --rm -e DATASETS=lineitem -e SINKS=csv -e TRANSFER_CONFIG=transfer_multi bench
docker compose run --build --rm -e DATASETS="acs iot icu" -e SINKS=csv -e TRANSFER_CONFIG=transfer_multi -e JDBC=faithful -e JDBC_HEAP_MB=40000 bench
```

In tmux, press `Ctrl-b`, then `d` to leave it running; log back in and run `tmux attach` to check on it.

What the options do:

| Option | Effect |
|---|---|
| `DATASETS` | Which datasets to time |
| `SINKS=csv` | Time Postgres → CSV, the transfer Fig. 9b measures |
| `TRANSFER_CONFIG=transfer_multi` | Run our XDBC with several workers per stage (8 readers, 4 writers), like the original's threads |
| `JDBC=faithful` | Add JDBC, loading each table into memory exactly like the original |
| `JDBC_HEAP_MB=40000` | Let JDBC use 40 GB of memory; less stalls on iot |

The first command times XDBC and native on lineitem. The second adds JDBC on the other three datasets; like the original, JDBC isn't run on lineitem, which Fig. 9b shows as "Timeout after 20m". Each command downloads the datasets it needs the first time (~15 GB of CSV in total).

### 5. Read the results

Each command ends with a table of median seconds (3 rounds) per dataset. "Ours" is our Go XDBC; "Native" is `postgres_fdw`; "JDBC" is `jdbc_fdw`. Every timed run is also saved in `bench-results/<run id>.jsonl`.

Expected, from our run (seconds, Postgres → CSV, CloudLab xl170). Your times will differ by machine; the order should not: XDBC fastest, JDBC slowest.

| | lineitem | acs | iot | icu |
|---|---|---|---|---|
| XDBC (ours) | 131.9 | 11.5 | 37.3 | 23.8 |
| Native | 426.5 | 55.1 | 153.8 | 78.1 |
| JDBC | timeout | 210.9 | 379.0 | 190.0 |

Full figures, next to the original C++ artifact:
- [8 readers](https://claude.ai/artifact/LT7oPDtRSYtc62UjYX729j): the current `transfer_multi` setting, matching the original's `--read-parallelism 8`.
- [3 readers](https://claude.ai/artifact/2b4dNbj2Kcgzk8qqm43GY8): an earlier setting, for comparison.

Options (other datasets, rounds, Postgres → Postgres, JDBC streaming for small machines) are in [`bench/README.md`](bench/README.md).

### If something goes wrong

| Problem | Fix |
|---|---|
| `make e2e-all` or the benchmark says it can't connect to Docker | Start Docker Desktop (Mac), or log out and back in after step 1 (Linux) |
| A benchmark run stopped partway (sleep, dropped SSH, Ctrl-C) | Run the same command again. Downloaded datasets are kept; a half-finished download starts over |
| Out of disk | `docker system prune -f`, then run the command again |
| JDBC fails or stalls | The machine has less than 64 GB RAM; the XDBC and native results are still valid |
| Start completely fresh | `docker compose --profile bench down -v` deletes the benchmark's databases and downloaded data |

## Explore the data (optional)

Not needed for Fig. 9b. These commands run one XDBC transfer at a time so you can look at the data.

### On the 128-row samples

```sh
make up DATASET=lineitem         # start both databases, our server and client
make seed DATASET=lineitem       # load the 128-row sample into the source database
make transfer DATASET=lineitem   # copy it to the target database with XDBC
make verify DATASET=lineitem     # compare target to source (row count + SHA-256)
make export DATASET=lineitem     # write the target table to exports/lineitem.csv
```

To write a CSV file with XDBC instead of a target table, restart the client with the CSV sink, then transfer:

```sh
make up DATASET=lineitem SINK_TYPE=csv
make transfer DATASET=lineitem SINK_TYPE=csv   # writes exports/lineitem.csv (no header)
make verify DATASET=lineitem SINK_TYPE=csv
```

Both write `exports/lineitem.csv`, so the second replaces the first. To use several workers per stage, add `TRANSFER_CONFIG=transfer_multi` to every command ([details](docs/configuration.md#workers)). To start a transfer over HTTP instead of `make transfer`:

```sh
curl -X POST http://localhost:8080/transfer
# {"rows":128,"elapsed_ms":12}
```

### On a full dataset

```sh
make fetch DATASET=acs TRANSFER_TIMEOUT=30m      # download to data/acs.csv
make up DATASET=acs TRANSFER_TIMEOUT=30m
make load DATASET=acs TRANSFER_TIMEOUT=30m       # load the full file into the source database
make transfer DATASET=acs TRANSFER_TIMEOUT=30m
make verify DATASET=acs TRANSFER_TIMEOUT=30m
make export DATASET=acs TRANSFER_TIMEOUT=30m
```

Use `make load`, not `make seed`, for full data: `seed` and `e2e` replace the source table with the 128-row sample. Lineitem is 60M rows and may need a longer timeout (e.g. `TRANSFER_TIMEOUT=1h`).

### Inspect and stop

```sh
docker compose ps
docker compose logs -f server client
make down                 # stop; keeps the data
docker compose down -v    # stop and delete this project's databases
```

Default host ports are client `8080`, source PostgreSQL `5433`, and sink PostgreSQL `5434`, all bound to localhost. Both databases use database `xdbc_test`, user `postgres`, and password `postgres`. How transfers behave on failure and under concurrent requests is in [Architecture](docs/architecture.md).

## Run on separate machines

Use `make up-source` on the source host and `make up-target` on the target host, with `SERVER_ADDR` pointing to the source IP and port. Bind the source transfer and database ports to the experiment interface. See the [two-host guide](docs/multi-machine.md) for complete Compose and native CloudLab commands.

## Tests and documentation

```sh
make test           # Go race tests and vet; requires Go 1.26
make test-postgres  # live adapter and scalar round-trip tests
```

CI runs these checks plus the four-dataset Snappy E2E matrix. Both adapters support NULL and all [row scalar types](docs/row-v1.md#field-encodings).

- [Architecture](docs/architecture.md): lifecycle, HTTP API, and failure behavior.
- [Configuration](docs/configuration.md): dataset selection, settings, and environment variables.
- [Two-host deployment](docs/multi-machine.md): separate source/target hosts, with or without containers.
- [Component guide](docs/README.md): protocol, codecs, adapters, pools, and queues.
- [CSV sink guide](docs/csv-sink-v1.md): CSV output format and client configuration.
- [Dataset guide](testdata/README.md): schemas, source archives, and fixture checksums.
