"""Check whether newer transactions still look like the ones the model learned from.

Usage: python training/drift.py [new_data.csv]   (default: data/test.csv)
"""

import json
import sys

import numpy as np
import pandas as pd
from xgboost import XGBClassifier

# Rule-of-thumb limits for the Population Stability Index (PSI).
MODERATE, MAJOR = 0.1, 0.25


def psi(reference, new, bins=10):
    """How differently two sets of numbers are spread. 0 means identical."""
    # Bins that each hold about a tenth of the reference data.
    inner = np.unique(np.quantile(reference, np.linspace(0, 1, bins + 1))[1:-1])
    edges = np.concatenate([[-np.inf], inner, [np.inf]])

    def shares(values):
        counts = np.histogram(values, edges)[0]
        return np.clip(counts / len(values), 1e-4, None)  # avoid log(0)

    before, after = shares(reference), shares(new)
    return float(np.sum((after - before) * np.log(after / before)))


def level(value):
    if value >= MAJOR:
        return "major"
    return "moderate" if value >= MODERATE else "stable"


def main():
    path = sys.argv[1] if len(sys.argv) > 1 else "data/test.csv"
    train, val, new = (pd.read_csv(p) for p in ("data/train.csv", "data/val.csv", path))
    with open("model/metadata.json") as file:
        metadata = json.load(file)
    features, threshold = metadata["features"], metadata["threshold"]

    results = pd.Series({f: psi(train[f], new[f]) for f in features}).sort_values(ascending=False)
    print(f"Columns in {path} compared with the training data:")
    for name, value in results[results >= MODERATE].items():
        print(f"  {name:8} PSI={value:.3f}  {level(value)}")
    print(f"  {(results < MODERATE).sum()} of {len(results)} columns are stable")

    # Scores are compared with validation: on training data the model looks more sure than it is.
    model = XGBClassifier()
    model.load_model("model/model.json")
    before, after = (model.predict_proba(d[features])[:, 1] for d in (val, new))
    value = psi(before, after)
    print(f"\nModel scores compared with validation: PSI={value:.3f}  {level(value)}")
    print(f"Share flagged: {np.mean(before >= threshold):.3%} then, {np.mean(after >= threshold):.3%} now")


if __name__ == "__main__":
    main()
