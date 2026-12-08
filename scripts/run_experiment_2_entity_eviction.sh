#!/usr/bin/env bash

set -euo pipefail

cd "$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
mkdir -p results/experiment_2

datasets=(dblp ncvoter musicbrainz)
replicas="${REPETICOES:-10}"
seed="${SEED:-20260907}"
output="${LOG_ARQUIVO:-results/experiment_2/execution.log}"

: > "$output"
printf 'Experiment 2: entity eviction and block eviction\n' | tee -a "$output"

for dataset in "${datasets[@]}"; do
    csv="results/experiment_2/entity_eviction_and_block_eviction-${dataset}.csv"
    printf 'Running %s\n' "$dataset" | tee -a "$output"

    if ! uv run python experiments/experiment_2_entity_eviction_and_block_eviction.py \
        --dataset-type "$dataset" \
        --repeticoes "$replicas" \
        --seed "$seed" \
        --saida-csv "$csv" 2>&1 | tee -a "$output"; then
        exit 1
    fi
done
