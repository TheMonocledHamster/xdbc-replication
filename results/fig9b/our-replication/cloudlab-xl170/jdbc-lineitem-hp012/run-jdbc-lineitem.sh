#!/bin/bash
# Faithful JDBC on full lineitem, querytimeout 1200 and QUERY_TIMEOUT 20m (harness defaults). Code 7ea0520.
cd /mydata/pr48
export BENCH_DATA=/mydata/bench-data
( while true; do echo "$(date -u +%FT%TZ) $(sudo docker stats --no-stream --format "{{.Name}} {{.MemUsage}} {{.CPUPerc}}" 2>/dev/null | tr "\n" " ")"; sleep 30; done ) > mem.log 2>&1 &
MON=$!
echo "START $(date -u +%FT%TZ)" > status
sudo -E docker compose -p xdbcbench run --build --rm \
  -e DATASETS=lineitem -e SINKS=csv -e TRANSFER_CONFIG=transfer_multi \
  -e JDBC=faithful -e JDBC_HEAP_MB=40000 -e ROUNDS=1 \
  -e MACHINE="CloudLab xl170 hp012 (Xeon E5-2640 v4, 20 threads, 62 GB)" bench > run.log 2>&1
echo "EXIT $? $(date -u +%FT%TZ)" >> status
kill $MON
