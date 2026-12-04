# Fig. 9b results (Postgres → CSV)

Raw data behind our Fig. 9b replication. Data only: nothing here is read by the code.
Chart page: https://claude.ai/artifact/LT7oPDtRSYtc62UjYX729j

All final numbers are from CloudLab Utah **xl170** nodes (Xeon E5-2640 v4, 10 cores / 20 threads, 62 GB),
one node per run. Seconds, Postgres → CSV, lower is faster.

## Final figure

**(a) Original C++ artifact** (authors' code, build fixes only), median of 3

| | lineitem | acs | iot | icu |
|---|---|---|---|---|
| XDBC | 107.3 | 19.3 | 43.3 | 25.3 |
| Native | 485.1 | 63.7 | 174.0 | 89.3 |
| JDBC | Timeout after 20m (ran 6,411 s, then failed, 0 rows) | 246.7 | 482.0 | 233.5 |

**(b) Our Go replication**

| | lineitem | acs | iot | icu |
|---|---|---|---|---|
| XDBC (8 readers, 4 writers), median of 3 | 131.9 | 11.5 | 37.3 | 23.8 |
| Native, median of 3 | 426.5 | 55.1 | 153.8 | 78.1 |
| JDBC (faithful, 40 GB heap) | 928.1 (1 run, all rows) | 210.9 | 379.0 | 190.0 |

## Where each number comes from

| Numbers | File |
|---|---|
| (a) XDBC, native, JDBC acs/iot/icu | `original-artifact/cloudlab-xl170/authors-9b-cloudlab.csv` (columns: fdw, dataset, run, seconds, round, rows_out) |
| (a) JDBC lineitem | `original-artifact/cloudlab-xl170/jdbc-lineitem-hp012/` |
| (b) XDBC | `our-replication/cloudlab-xl170/runs/20261120T211808Z` (acs), `…211931Z` (iot), `…212305Z` (icu), `…212523Z` (lineitem) |
| (b) Native | `our-replication/cloudlab-xl170/runs/20261120T025045Z.jsonl` |
| (b) JDBC acs/iot/icu | `our-replication/cloudlab-xl170/runs/20261120T060550Z.jsonl` |
| (b) JDBC lineitem | `our-replication/cloudlab-xl170/jdbc-lineitem-hp012/20261203T225109Z.jsonl` |

Each `.jsonl` file is one harness run, one line per timed run (dataset, system, sink, round, seconds, rows, ok, config).
Rows with `"ok":false` are failed runs (for example the multi-writer CSV runs before PR #51).

## JDBC on lineitem

The original artifact's script never runs JDBC on lineitem: it writes 0
([run_experiments_for_datasets.sh L124–133](https://github.com/polydbms/xdbc-sigmod-ari/blob/b5092474d1bb9f8dda139d97ca2941507a78e321/experiment_files/run_experiments_for_datasets.sh#L124-L133)),
and its plot turns 0 into "Timeout after 20m". We ran it on both sides on 2026-12-03 (node hp012):

- **Original artifact:** a copy of their script with two changes, the skip removed and the limit raised from 900 s to 1200 s
  (`run_jdbc_lineitem.sh`). JDBC `querytimeout 1200`, `maxheapsize 40000`. It ran 23:38:22 → 01:25:14 UTC (6,411 s),
  then ended with `ERROR: remote server returned an error` and wrote no rows. The script recorded 1200 (timeout).
  Neither 20-minute limit stopped it. Our harness's source container (~7 GB) was still running on the node.
- **Our replication:** harness at commit `7ea0520`, faithful JDBC, 40 GB heap, `querytimeout 1200`, 20-minute limit.
  Finished in 928.1 s with all 59,986,052 rows. Peak target-container memory 39.0 GiB (`mem.log`).

## Other files

| Folder | What it is |
|---|---|
| `our-replication/cloudlab-xl170/runs/` | Every harness run on CloudLab, Nov 20–21: single- and multi-worker runs, CSV-writer tuning runs, the 50,001-row check (`20261121T184331Z`) |
| `our-replication/cloudlab-xl170/logs/` | Console logs from those runs (`run-ours.log` = the overnight full run) and a CPU profile (`probe-cpu.log`) |
| `original-artifact/cloudlab-xl170/aborted-run1.csv` | First rerun, stopped when JDBC on iot stalled at Java's default heap; restarted with 40 GB |
| `our-replication/mac-m5/` | Mac (M5, 16 GB) runs: acs quick run, and streaming JDBC on all four datasets (not faithful) |
| `original-artifact/mac-m5/` | Original artifact rerun on the Mac, 3 rounds (acs, icu, iot) |
