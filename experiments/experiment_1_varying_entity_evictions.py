import argparse
import csv
import math
import random
import statistics
import time
from collections import defaultdict, deque

import mmh3
import pandas as pd

from common import dataset_path, output_path


def str_to_minhash(text, q, seed):
    return min(mmh3.hash(text[i:i + q], seed) for i in range(len(text) - q + 1))


def load_dataset(dataset_type):
    if dataset_type == "dblp":
        blocking = pd.read_csv(dataset_path("DBLP.csv"), sep=",", encoding="utf-8", keep_default_na=False)
        matching = pd.read_csv(dataset_path("Scholar.csv"), sep=",", encoding="utf-8", keep_default_na=False)
        truth = pd.read_csv(dataset_path("truth.csv"), sep=",", encoding="utf-8", keep_default_na=False)
        blocking_id, matching_id = "id", "id"
        truth_blocking_id, truth_matching_id = "idDBLP", "idScholar"
        blocking_columns = ["id", "title", "authors"]
        matching_columns = ["id", "title", "authors"]
        total_truth_pairs = 5347
    elif dataset_type == "ncvoter":
        blocking = pd.read_csv(dataset_path("ncvoter42.csv"), sep=",", encoding="utf-8", keep_default_na=False)
        matching = pd.read_csv(dataset_path("perturbed_recordsNC_voter.csv"), sep=",", encoding="utf-8", keep_default_na=False)
        truth = pd.read_csv(dataset_path("ground_truthNC_voter.csv"), sep=",", encoding="utf-8", keep_default_na=False)
        blocking_id, matching_id = "ncid", "id"
        truth_blocking_id, truth_matching_id = "antigoId", "novoId"
        blocking_columns = ["ncid", "first_name", "last_name", "registr_dt", "age_at_year_end"]
        matching_columns = blocking_columns
        total_truth_pairs = 40893
    elif dataset_type == "musicbrainz":
        blocking = pd.read_csv(dataset_path("musicbrainz-200-A01.csv.dapo"), sep=",", encoding="utf-8", keep_default_na=False)
        matching = pd.read_csv(dataset_path("music_brainz-simple-mutated.csv"), sep=",", encoding="utf-8", keep_default_na=False)
        truth = pd.read_csv(dataset_path("ground_truth_music_brainz.csv"), sep=",", encoding="utf-8", keep_default_na=False)
        blocking_id, matching_id = "TID", "TID2"
        truth_blocking_id, truth_matching_id = "antigoidmusic2", "novoidmusic1"
        blocking_columns = ["TID", "title", "length", "artist", "album"]
        matching_columns = blocking_columns
        total_truth_pairs = len(truth)
    else:
        raise ValueError(f"Unknown dataset: {dataset_type}")

    truth_by_block = defaultdict(set)
    for block_id, match_id in truth[[truth_blocking_id, truth_matching_id]].itertuples(index=False, name=None):
        truth_by_block[block_id].add(match_id)

    blocking_records = [
        (row[0], (" " + " ".join(map(str, row[1:]))).lower())
        for row in blocking[blocking_columns].itertuples(index=False, name=None)
    ]
    matching_records = [
        (row[0], (" " + " ".join(map(str, row[1:]))).lower())
        for row in matching[matching_columns].itertuples(index=False, name=None)
    ]
    return blocking_records, matching_records, truth_by_block, total_truth_pairs


def run_replica(dataset_type, seed, discard_interval, max_block_size=1000):
    random.seed(seed)
    blocking_records, matching_records, truth_by_block, total_truth_pairs = load_dataset(dataset_type)

    eps = 0.1
    delta = 0.1
    hash_count = math.ceil(math.log(1 / delta) / (2 * eps**2))
    eps = 0.01
    sampled_hash_count = int(1 / (2 * eps))
    threshold = math.ceil(0.5 * sampled_hash_count)
    buckets = [{} for _ in range(hash_count)]

    tp = fp = pairs = 0
    blocking_time = matching_time = 0.0

    block_offset = 50
    match_offset = 50
    block_start = 1
    match_start = 1

    while True:
        start = time.perf_counter()
        block_end = min(block_start + block_offset, len(blocking_records))
        for index in range(block_start, block_end):
            record_id, text = blocking_records[index]
            for hash_index in range(hash_count):
                key = str_to_minhash(text, 2, hash_index)
                block = buckets[hash_index].setdefault(key, deque(maxlen=max_block_size))
                while block and block[0][1] < index - discard_interval:
                    block.popleft()
                block.append((record_id, index))
        blocking_time += time.perf_counter() - start

        start = time.perf_counter()
        match_end = min(match_start + match_offset, len(matching_records))
        for index in range(match_start, match_end):
            record_id, text = matching_records[index]
            counts = {}
            matches = set()
            for _ in range(sampled_hash_count):
                hash_index = random.randrange(hash_count)
                key = str_to_minhash(text, 2, hash_index)
                for block_id, _ in buckets[hash_index].get(key, ()):
                    count = counts.get(block_id, 0) + 1
                    counts[block_id] = count
                    if count == threshold:
                        matches.add(block_id)

            for block_id in matches:
                pairs += 1
                if record_id in truth_by_block.get(block_id, ()):
                    tp += 1
                else:
                    fp += 1
        matching_time += time.perf_counter() - start

        if match_end >= len(matching_records):
            break
        match_start += match_offset
        block_start += block_offset

    return {
        "blocking_s": blocking_time,
        "matching_s": matching_time,
        "tp": tp,
        "fp": fp,
        "pairs_no": pairs,
        "recall": tp / total_truth_pairs if total_truth_pairs else 0.0,
        "precision": tp / (tp + fp) if tp + fp else 0.0,
    }


def save_csv(results, path):
    path = output_path(path)
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=results[0].keys(), lineterminator="\n")
        writer.writeheader()
        writer.writerows(results)
    print(f"Results saved to: {path}")


def main():
    parser = argparse.ArgumentParser(description="Time-based entity discard experiment.")
    parser.add_argument("-d", "--dataset-type", choices=("dblp", "ncvoter", "musicbrainz"), default="dblp")
    parser.add_argument("-r", "--repeticoes", type=int, default=4)
    parser.add_argument("-s", "--seed", type=int, default=20260907)
    parser.add_argument("--elementos-para-descarte", "--discard-interval", type=int, default=100)
    parser.add_argument("-w", "--tamanho-bloco", type=int, default=1000)
    parser.add_argument("-o", "--saida-csv", "--output", default=None)
    args = parser.parse_args()

    if args.repeticoes < 1 or args.tamanho_bloco < 1 or args.elementos_para_descarte < 1:
        parser.error("Replicas, block size, and discard interval must be positive.")

    results = []
    for replica in range(args.repeticoes):
        seed = args.seed + replica
        result = run_replica(args.dataset_type, seed, args.elementos_para_descarte, args.tamanho_bloco)
        result["replica"] = replica + 1
        result["seed"] = seed
        results.append(result)

    for metric in ("blocking_s", "matching_s", "tp", "fp", "pairs_no", "recall", "precision"):
        values = [result[metric] for result in results]
        print(f"{metric}: mean={statistics.mean(values):.6f} stdev={statistics.stdev(values) if len(values) > 1 else 0:.6f}")

    if args.saida_csv:
        save_csv(results, args.saida_csv)


if __name__ == "__main__":
    main()
