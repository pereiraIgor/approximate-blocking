#!/usr/bin/env bash

set -euo pipefail

cd "$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
mkdir -p results/experiment_3

datasets=(dblp ncvoter musicbrainz)
replicas="${REPETICOES:-10}"
seed="${SEED:-20260907}"
output="${LOG_ARQUIVO:-results/experiment_3/execution.log}"

: > "$output"
printf 'Experiment 3: global eviction technique\n' | tee -a "$output"

for dataset in "${datasets[@]}"; do
    csv="results/experiment_3/global_eviction-${dataset}.csv"
    printf 'Running %s\n' "$dataset" | tee -a "$output"

    if ! uv run python experiments/experiment_3_global_eviction.py \
        --dataset-type "$dataset" \
        --repeticoes "$replicas" \
        --seed "$seed" \
        --saida-csv "$csv" 2>&1 | tee -a "$output"; then
        exit 1
    fi
done
