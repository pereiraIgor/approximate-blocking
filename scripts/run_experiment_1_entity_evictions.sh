#!/usr/bin/env bash

set -euo pipefail

cd "$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

script="experiments/experiment_1_varying_entity_evictions.py"
dataset="dblp"
repeticoes="${REPETICOES:-4}"
seed="${SEED:-20260907}"
saida_dir="${SAIDA_DIR:-results/time_discard_scd}"
run_id="${RUN_ID:-$(date +%Y%m%d-%H%M%S)}"
log="${LOG_ARQUIVO:-$saida_dir/execucao-scd-$run_id.log}"
valores_descarte=(100 200 300 400 500)

mkdir -p "$saida_dir"

registrar() {
    printf '%s\n' "$*" | tee -a "$log"
}

registrar "Experimento 2 - descarte temporal - dataset SCD (DBLP + Scholar)"
registrar "Data/hora: $(date)"
registrar "Réplicas por configuração: $repeticoes"
registrar "Seed inicial: $seed"
registrar "Intervalos de descarte: ${valores_descarte[*]}"
registrar ""

for elementos in "${valores_descarte[@]}"; do
    csv="$saida_dir/resultados-scd-descarte-${elementos}-${run_id}.csv"
    registrar "Executando SCD com intervalo de descarte $elementos ($repeticoes réplicas)"

    if ! uv run python -u "$script" \
        --dataset-type "$dataset" \
        --repeticoes "$repeticoes" \
        --seed "$seed" \
        --elementos-para-descarte "$elementos" \
        --saida-csv "$csv" 2>&1 | tee -a "$log"; then
        registrar "ERRO: execução falhou para intervalo $elementos."
        exit 1
    fi

    if [[ ! -s "$csv" ]]; then
        registrar "ERRO: CSV ausente ou vazio: $csv"
        exit 1
    fi

    registrar "Concluído: $csv"
    registrar ""
done

registrar "Experimento concluído."
registrar "Log: $log"
