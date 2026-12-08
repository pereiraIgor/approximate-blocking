# Approximate Blocking Experiments

This repository contains the Python implementations and shell scripts for the experiments described in *Managing In-Memory Entity Blocks in a Streaming Context*.

## Requirements

- Python 3.10 or newer
- Linux/macOS shell for the scripts
- `uv` is optional, but the provided scripts use `uv run`

Create the environment and install dependencies:

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

The scripts require a dataset directory at `datasets/`. It must contain the DBLP/Scholar, NC Voter, and MusicBrainz files used by the selected experiments.

## Repository layout

- `experiments/`: Python experiment implementations
- `datasets/`: input datasets and ground-truth files
- `scripts/`: executable shell workflows
- `results/`: all CSV and log output
- `requirements.txt`: Python dependencies

## Run an experiment directly

Run every command from the repository root:

```bash
python experiments/baseline.py --dataset-type dblp --repeticoes 10 --seed 20260907 --saida-csv results/baseline-dblp.csv
python experiments/experiment_1_varying_entity_evictions.py --dataset-type dblp --repeticoes 4 --seed 20260907 --elementos-para-descarte 100 --saida-csv results/time_discard-dblp.csv
python experiments/experiment_5_progressive_offsets.py --dataset-type ncvoter --repeticoes 3 --seed 20260907 --saida-csv results/different_offsets-ncvoter.csv
python experiments/experiment_4_entity_lifetime.py --dataset-type dblp --estrategia bloco --tamanho-bloco 1000
```

Use `-h` with any Python script to see its complete command-line options.

## Run the shell workflows

```bash
bash scripts/run_baseline.sh
bash scripts/run_experiment_1_entity_evictions.sh
bash scripts/run_experiment_2_entity_eviction.sh
bash scripts/run_experiment_3_global_eviction.sh
bash scripts/run_experiment_4_entity_lifetime.sh
bash scripts/run_experiment_5_progressive_offsets.sh
bash scripts/run_experiment_6_no_eviction.sh
```

Environment variables can tune the workflows:

- `REPETICOES`: number of replicas
- `SEED`: initial random seed
- `TAMANHO_BLOCO`: block size
- `SAIDA_DIR`: custom results subdirectory
- `LOG_ARQUIVO`: custom log path

Example:

```bash
REPETICOES=2 SEED=20260907 bash scripts/run_baseline.sh
```

## Experiment mapping

1. `experiment_1_varying_entity_evictions.py`: varying the number of entity evictions
2. `experiment_2_entity_eviction_and_block_eviction.py`: entity eviction and block eviction techniques
3. `experiment_3_global_eviction.py`: global eviction technique
4. `experiment_4_entity_lifetime.py`: entity lifetime in blocks
5. `experiment_5_progressive_offsets.py`: progressive offsets
6. `experiment_6_no_eviction.py`: impact of the absence of eviction techniques

`baseline.py` provides the baseline execution. `legacy_discard.py` is retained as a legacy implementation and is not part of the six renamed experiments.

## Output

CSV files and logs are stored under `results/` by default. Do not run experiments from inside `experiments/`; use the repository root or the provided shell scripts.

## Related artifact

The ExpBlock artifact associated with the related work is available at https://github.com/dimkar121/ExpBlock.
