"""Score independent ECOD-style tail probabilities against fixed reference sessions."""
import numpy as np
from scipy.stats import spearmanr

from src.domain.numeric import matrix, number


FIELDS = ("dwell_s", "button_presses", "segments_played")
SEED = 61641


def contributions(fitting, scored):
    n = len(fitting)
    centered = fitting - np.mean(fitting, axis=0)
    scale = np.sqrt(np.mean(centered ** 2, axis=0))
    standardized = np.divide(centered, scale, out=np.zeros_like(centered), where=scale > 0)
    skewness = np.mean(standardized ** 3, axis=0)
    low = []
    high = []
    for fit, score in zip(fitting.T, scored.T):
        ordered = np.sort(fit)
        low.append(-np.log((1 + np.searchsorted(ordered, score, side="right")) / (n + 1)))
        high.append(-np.log((1 + n - np.searchsorted(ordered, score, side="left")) / (n + 1)))
    left = np.stack(low, axis=1)
    right = np.stack(high, axis=1)
    skew_tail = np.where(skewness < 0.0, left, np.where(skewness > 0.0, right, left + right))
    return np.maximum(np.maximum(left, right), skew_tail), left, right


def evaluate(rows, params):
    values = matrix(rows, FIELDS)
    ordered = np.array(sorted(range(len(rows)), key=lambda i: rows[i]["id"]))
    shuffled = np.random.default_rng(SEED).permutation(ordered)
    holdout = shuffled[::5]
    reference = np.delete(shuffled, np.s_[::5])
    if np.count_nonzero(np.ptp(values[reference], axis=0)) < 2:
        raise ValueError("Collect variation in at least two session measures before estimating tails.")
    weights, left, right = contributions(values[reference], values)
    scores = weights.sum(axis=1)
    independent_a, independent_b = np.array_split(reference, 2)
    test_a = contributions(values[independent_a], values[holdout])[0].sum(axis=1)
    test_b = contributions(values[independent_b], values[holdout])[0].sum(axis=1)
    stability = (
        spearmanr(test_a, test_b).statistic
        if np.ptp(test_a) > 0 and np.ptp(test_b) > 0
        else 0.0
    )
    cutoff = np.quantile(scores[reference], 1.0 - params.review_fraction)
    records = []
    for i, row in enumerate(rows):
        dominant = int(weights[i].argmax())
        records.append({
            "id": row["id"], "station": row["station"], "session_window": row["session_window"],
            "tail_score": number(scores[i]), "dominant_channel": FIELDS[dominant],
            "dominant_tail": "low" if left[i, dominant] >= right[i, dominant] else "high",
            "dominant_reading": row[FIELDS[dominant]],
            "review": bool(scores[i] > cutoff),
        })
    return {
        "metrics": {
            "holdout_rank_stability": number(stability),
            "holdout_flagged_share": number(np.mean(scores[holdout] > cutoff)),
            "flagged_sessions": sum(row["review"] for row in records),
        },
        "diagnostics": {
            "fitting_rows": len(reference), "holdout_rows": len(holdout),
            "stability_reference_rows": [len(independent_a), len(independent_b)], "cutoff": number(cutoff),
            "sample_seed": SEED, "review_fraction": params.review_fraction,
        },
        "records": records,
    }
