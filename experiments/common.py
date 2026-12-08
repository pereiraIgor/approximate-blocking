from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parent.parent
DATASETS_DIR = REPOSITORY_ROOT / "datasets"
RESULTS_DIR = REPOSITORY_ROOT / "results"


def dataset_path(filename):
    return DATASETS_DIR / filename


def output_path(path=None, default_filename="results.csv"):
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    if path is None:
        return RESULTS_DIR / default_filename

    candidate = Path(path)
    if candidate.is_absolute():
        candidate.parent.mkdir(parents=True, exist_ok=True)
        return candidate

    relative = candidate
    if relative.parts and relative.parts[0] == "results":
        result = REPOSITORY_ROOT / relative
    else:
        result = RESULTS_DIR / relative
    result.parent.mkdir(parents=True, exist_ok=True)
    return result
