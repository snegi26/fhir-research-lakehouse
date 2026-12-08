"""M6: 30-day readmission risk on ``research.readmission_cohort`` (de-identified zone only).

Split: temporal holdout on the last ``ml.test_fraction`` of index discharge dates, and by patient: a patient
with any test episode contributes no training episode. Models: logistic regression (baseline) and
histogram gradient boosting, compared with the LACE index. Tracked in MLflow (local file store).
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from frl.config import REPO_ROOT, Settings
from frl.log import get_logger, run_id
from frl.ml.features import BOOLEAN, CATEGORICAL, FEATURES, LABEL, NUMERIC
from frl.util import update_manifest, write_json

MODEL_CARD = REPO_ROOT / "docs" / "MODEL_CARD.md"
EXPERIMENT = "readmission-30d"
N_BOOTSTRAP = 1000
SKOPS_TRUSTED_TYPES = [
    "numpy.dtype",  # held by the fitted imputer and one-hot encoder
    "sklearn.ensemble._hist_gradient_boosting.predictor.TreePredictor",  # HistGradientBoosting trees
]


@dataclass(frozen=True)
class Split:
    train: pd.DataFrame
    test: pd.DataFrame
    cutoff: pd.Timestamp
    dropped_train_episodes: int


def load_cohort(settings: Settings) -> pd.DataFrame:
    from frl.spark import pathling_context

    pc = pathling_context(settings)
    df: pd.DataFrame = pc.spark.table("research.readmission_cohort").toPandas()
    pc.spark.stop()
    return df.sort_values(["discharge_ts", "episode_id"]).reset_index(drop=True)


def temporal_patient_split(df: pd.DataFrame, test_fraction: float) -> Split:
    cutoff = df["discharge_ts"].quantile(1 - test_fraction)
    test = df[df["discharge_ts"] > cutoff]
    test_patients = set(test["patient_id"])
    before = df[df["discharge_ts"] <= cutoff]
    train = before[~before["patient_id"].isin(test_patients)]
    return Split(train.reset_index(drop=True), test.reset_index(drop=True), cutoff, len(before) - len(train))


def _matrix(df: pd.DataFrame) -> pd.DataFrame:
    x = df[FEATURES].copy()
    for col in BOOLEAN:
        x[col] = x[col].astype(float)
    for col in NUMERIC:
        x[col] = x[col].astype(float)
    return x


def build_models(random_state: int) -> dict[str, Any]:
    from sklearn.compose import ColumnTransformer
    from sklearn.ensemble import HistGradientBoostingClassifier
    from sklearn.impute import SimpleImputer
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import Pipeline
    from sklearn.preprocessing import OneHotEncoder, StandardScaler

    def preprocess(scale: bool) -> ColumnTransformer:
        numeric = [("impute", SimpleImputer(strategy="median", add_indicator=True))]
        if scale:
            numeric.append(("scale", StandardScaler()))
        return ColumnTransformer(
            [
                ("num", Pipeline(numeric), NUMERIC + BOOLEAN),
                ("cat", OneHotEncoder(handle_unknown="ignore"), CATEGORICAL),
            ]
        )

    return {
        "logistic_regression": Pipeline(
            [
                ("prep", preprocess(scale=True)),
                ("model", LogisticRegression(C=0.5, max_iter=5000)),
            ]
        ),
        "hist_gradient_boosting": Pipeline(
            [
                ("prep", preprocess(scale=False)),
                (
                    "model",
                    HistGradientBoostingClassifier(
                        max_depth=3,
                        learning_rate=0.05,
                        max_iter=200,
                        l2_regularization=1.0,
                        min_samples_leaf=20,
                        random_state=random_state,
                    ),
                ),
            ]
        ),
    }


def lace_model() -> Any:
    """LACE mapped to a probability with a one-variable logistic fit on the training set."""
    from sklearn.compose import ColumnTransformer
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import Pipeline

    return Pipeline(
        [
            ("select", ColumnTransformer([("lace", "passthrough", ["lace_score"])])),
            ("model", LogisticRegression(max_iter=1000)),
        ]
    )


def bootstrap_auc_ci(y: np.ndarray, p: np.ndarray, seed: int) -> tuple[float, float]:
    from sklearn.metrics import roc_auc_score

    rng = np.random.default_rng(seed)
    scores = []
    for _ in range(N_BOOTSTRAP):
        idx = rng.integers(0, len(y), len(y))
        if y[idx].min() != y[idx].max():
            scores.append(roc_auc_score(y[idx], p[idx]))
    if not scores:
        return float("nan"), float("nan")
    lo, hi = np.percentile(scores, [2.5, 97.5])
    return float(lo), float(hi)


def evaluate(y: np.ndarray, p: np.ndarray, threshold: float, seed: int) -> dict[str, Any]:
    from sklearn.calibration import calibration_curve
    from sklearn.metrics import average_precision_score, brier_score_loss, confusion_matrix, roc_auc_score

    tn, fp, fn, tp = confusion_matrix(y, (p >= threshold).astype(int), labels=[0, 1]).ravel()
    frac_pos, mean_pred = calibration_curve(y, p, n_bins=8, strategy="quantile")
    lo, hi = bootstrap_auc_ci(y, p, seed)
    return {
        "n": len(y),
        "positives": int(y.sum()),
        "auroc": float(roc_auc_score(y, p)),
        "auroc_95ci": [lo, hi],
        "auprc": float(average_precision_score(y, p)),
        "prevalence": float(y.mean()),
        "brier": float(brier_score_loss(y, p)),
        "threshold": float(threshold),
        "confusion_matrix": {"tn": int(tn), "fp": int(fp), "fn": int(fn), "tp": int(tp)},
        "sensitivity": float(tp / (tp + fn)) if tp + fn else None,
        "specificity": float(tn / (tn + fp)) if tn + fp else None,
        "ppv": float(tp / (tp + fp)) if tp + fp else None,
        "calibration": {"mean_predicted": mean_pred.tolist(), "fraction_positive": frac_pos.tolist()},
    }


def subgroups(df: pd.DataFrame, p: np.ndarray) -> dict[str, list[dict[str, Any]]]:
    from sklearn.metrics import roc_auc_score

    out: dict[str, list[dict[str, Any]]] = {}
    for col in ("sex", "age_band"):
        rows = []
        for value, idx in df.groupby(col).groups.items():
            y = df.loc[idx, LABEL].to_numpy()
            pi = p[df.index.get_indexer(idx)]
            rows.append(
                {
                    "group": str(value),
                    "n": len(y),
                    "positives": int(y.sum()),
                    "auroc": float(roc_auc_score(y, pi)) if 0 < y.sum() < len(y) else None,
                    "observed_rate": float(y.mean()),
                    "mean_predicted": float(pi.mean()),
                }
            )
        out[col] = sorted(rows, key=lambda r: r["group"])
    return out


def plot_curves(
    results: dict[str, dict[str, Any]], y: np.ndarray, preds: dict[str, np.ndarray], out: Path
) -> list[Path]:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from sklearn.metrics import precision_recall_curve, roc_curve

    out.mkdir(parents=True, exist_ok=True)
    paths = []
    fig, axes = plt.subplots(1, 3, figsize=(15, 4.5))
    for name, p in preds.items():
        fpr, tpr, _ = roc_curve(y, p)
        axes[0].plot(fpr, tpr, label=f"{name} (AUROC {results[name]['auroc']:.3f})")
        prec, rec, _ = precision_recall_curve(y, p)
        axes[1].plot(rec, prec, label=f"{name} (AUPRC {results[name]['auprc']:.3f})")
        cal = results[name]["calibration"]
        axes[2].plot(
            cal["mean_predicted"],
            cal["fraction_positive"],
            marker="o",
            label=f"{name} (Brier {results[name]['brier']:.3f})",
        )
    axes[0].plot([0, 1], [0, 1], "k--", lw=0.8)
    axes[1].axhline(y.mean(), color="k", ls="--", lw=0.8)
    hi = max(max(r["calibration"]["mean_predicted"] + r["calibration"]["fraction_positive"]) for r in results.values())
    axes[2].plot([0, hi], [0, hi], "k--", lw=0.8)
    for ax, title, xl, yl in (
        (axes[0], "ROC (test)", "False positive rate", "True positive rate"),
        (axes[1], "Precision-recall (test)", "Recall", "Precision"),
        (axes[2], "Calibration (test, quantile bins)", "Mean predicted risk", "Observed readmission rate"),
    ):
        ax.set_title(title)
        ax.set_xlabel(xl)
        ax.set_ylabel(yl)
        ax.legend(fontsize=8)
    fig.suptitle("30-day readmission, synthetic data (research demo, not clinically validated)", fontsize=10)
    fig.tight_layout()
    path = out / "ml_curves.png"
    fig.savefig(path, dpi=120)
    plt.close(fig)
    paths.append(path)
    return paths


def _log_mlflow(
    settings: Settings,
    name: str,
    model: Any,
    x_train: pd.DataFrame,
    params: dict[str, Any],
    metrics: dict[str, Any],
    artifacts: list[Path],
) -> str:
    import mlflow
    from mlflow.models import infer_signature

    mlruns = settings.path("mlruns")
    mlruns.mkdir(parents=True, exist_ok=True)
    # Local SQLite tracking store; artifacts on the local filesystem next to it.
    mlflow.set_tracking_uri(f"sqlite:///{mlruns / 'mlflow.db'}")
    if mlflow.get_experiment_by_name(EXPERIMENT) is None:
        mlflow.create_experiment(EXPERIMENT, artifact_location=(mlruns / "artifacts").as_uri())
    mlflow.set_experiment(EXPERIMENT)
    with mlflow.start_run(run_name=f"{name}-{run_id()}") as run:
        mlflow.set_tags({"frl_run_id": run_id(), "data_zone": "research", "data": "synthetic (Synthea)"})
        mlflow.log_params(params)
        mlflow.log_metrics({k: v for k, v in metrics.items() if isinstance(v, (int, float))})
        for path in artifacts:
            mlflow.log_artifact(str(path))
        if hasattr(model, "predict_proba"):
            sample = x_train.head(5)
            signature = infer_signature(sample, model.predict_proba(sample)[:, 1])
            mlflow.sklearn.log_model(
                model,
                name="model",
                signature=signature,
                input_example=sample,
                # Reviewed types for models this pipeline writes itself (never load models from elsewhere).
                skops_trusted_types=SKOPS_TRUSTED_TYPES,
            )
        return str(run.info.run_id)


def run_ml(settings: Settings) -> dict[str, Any]:
    log = get_logger()
    seed = settings.ml.random_state
    df = load_cohort(settings)
    split = temporal_patient_split(df, settings.ml.test_fraction)
    x_train, x_test = _matrix(split.train), _matrix(split.test)
    y_train, y_test = split.train[LABEL].to_numpy(), split.test[LABEL].to_numpy()
    log.info(
        "ml.split",
        train=len(y_train),
        test=len(y_test),
        train_pos=int(y_train.sum()),
        test_pos=int(y_test.sum()),
        cutoff=str(split.cutoff),
    )

    split_summary = {
        "method": "temporal holdout on discharge date + patient-disjoint",
        "test_fraction": settings.ml.test_fraction,
        "cutoff_discharge_ts_shifted": str(split.cutoff),
        "train_episodes": len(y_train),
        "train_positives": int(y_train.sum()),
        "test_episodes": len(y_test),
        "test_positives": int(y_test.sum()),
        "train_episodes_dropped_patient_overlap": split.dropped_train_episodes,
        "train_patients": int(split.train["patient_id"].nunique()),
        "test_patients": int(split.test["patient_id"].nunique()),
    }
    if len(set(y_train)) < 2 or len(set(y_test)) < 2:
        # Small samples (for example the 50-patient CI run) can lack readmissions in one split.
        skipped: dict[str, Any] = {
            "run_id": run_id(),
            "status": "insufficient_data",
            "split": split_summary,
            "reason": "training or test split has only one outcome class; increase the population",
        }
        write_json(settings.path("reports") / "ml_eval.json", skipped)
        update_manifest("ml", {"status": "insufficient_data", "split": split_summary})
        log.warning("ml.insufficient_data", **split_summary)
        return skipped

    fitted: dict[str, Any] = build_models(seed)
    fitted["lace_index"] = lace_model()
    preds: dict[str, np.ndarray] = {}
    results: dict[str, dict[str, Any]] = {}
    for name, model in fitted.items():
        train_x = split.train[["lace_score"]] if name == "lace_index" else x_train
        test_x = split.test[["lace_score"]] if name == "lace_index" else x_test
        model.fit(train_x, y_train)
        p_train = model.predict_proba(train_x)[:, 1]
        threshold = float(np.quantile(p_train, 0.9))  # flag the top decile of training risk
        preds[name] = model.predict_proba(test_x)[:, 1]
        results[name] = evaluate(y_test, preds[name], threshold, seed)
        results[name]["subgroups"] = subgroups(split.test, preds[name])
        log.info(
            "ml.model",
            model=name,
            auroc=results[name]["auroc"],
            auprc=results[name]["auprc"],
            brier=results[name]["brier"],
        )

    plots = plot_curves(results, y_test, preds, settings.path("reports") / "ml")
    payload: dict[str, Any] = {
        "run_id": run_id(),
        "data": "research.readmission_cohort (de-identified, synthetic)",
        "status": "ok",
        "split": split_summary,
        "features": FEATURES,
        "threshold_rule": "top decile of predicted risk on the training set",
        "lace": "computed from available fields: L=los_days, A=EMER encounter <=24 h before admission, "
        "C=Charlson score from SNOMED CT codes, E=ED visits in prior 182 days",
        "models": results,
        "plots": [str(p.relative_to(settings.path("reports"))) for p in plots],
    }
    eval_path = settings.path("reports") / "ml_eval.json"
    write_json(eval_path, payload)
    mlflow_runs = {}
    for name, model in fitted.items():
        metrics = {k: v for k, v in results[name].items() if isinstance(v, (int, float))}
        params = {"model": name, "features": len(FEATURES), "seed": seed, "split_cutoff": str(split.cutoff)}
        if name != "lace_index":
            params.update(
                {
                    k: str(v)
                    for k, v in model.named_steps["model"].get_params().items()
                    if isinstance(v, (int, float, str, bool)) or v is None
                }
            )
        train_x = split.train[["lace_score"]] if name == "lace_index" else x_train
        mlflow_runs[name] = _log_mlflow(settings, name, model, train_x, params, metrics, [eval_path, *plots])
    payload["mlflow_runs"] = mlflow_runs
    write_json(eval_path, payload)
    update_model_card(payload)
    update_manifest(
        "ml",
        {
            "models": {k: {"auroc": v["auroc"], "auprc": v["auprc"], "brier": v["brier"]} for k, v in results.items()},
            "split": payload["split"],
        },
    )
    return payload


def _fmt(v: Any) -> str:
    return "n/a" if v is None else f"{v:.3f}" if isinstance(v, float) else str(v)


def metrics_markdown(payload: dict[str, Any]) -> str:
    s = payload["split"]
    lines = [
        f"Run `{payload['run_id']}`. Test set: {s['test_episodes']} index episodes ({s['test_positives']} "
        f"readmissions) from {s['test_patients']} patients; training set: {s['train_episodes']} episodes "
        f"({s['train_positives']} readmissions) from {s['train_patients']} patients. "
        f"{s['train_episodes_dropped_patient_overlap']} earlier episodes of test patients were dropped from "
        "training to keep the split patient-disjoint.",
        "",
        "| Model | AUROC (95% bootstrap CI) | AUPRC | Brier | Sensitivity | Specificity | PPV |",
        "|---|---|---|---|---|---|---|",
    ]
    for name, r in payload["models"].items():
        lo, hi = r["auroc_95ci"]
        lines.append(
            f"| {name} | {r['auroc']:.3f} ({lo:.3f}-{hi:.3f}) | {r['auprc']:.3f} | {r['brier']:.3f} | "
            f"{_fmt(r['sensitivity'])} | {_fmt(r['specificity'])} | {_fmt(r['ppv'])} |"
        )
    lines += [
        "",
        f"Threshold: {payload['threshold_rule']}. Prevalence in test: "
        f"{next(iter(payload['models'].values()))['prevalence']:.3f}.",
        "",
        "Subgroups (gradient boosting, test set):",
        "",
        "| Attribute | Group | n | Readmissions | AUROC | Observed rate | Mean predicted |",
        "|---|---|---|---|---|---|---|",
    ]
    for attr, rows in payload["models"]["hist_gradient_boosting"]["subgroups"].items():
        for r in rows:
            lines.append(
                f"| {attr} | {r['group']} | {r['n']} | {r['positives']} | {_fmt(r['auroc'])} | "
                f"{r['observed_rate']:.3f} | {r['mean_predicted']:.3f} |"
            )
    return "\n".join(lines)


def update_model_card(payload: dict[str, Any]) -> None:
    """Replace the generated metrics block in docs/MODEL_CARD.md."""
    if not MODEL_CARD.exists():
        return
    text = MODEL_CARD.read_text()
    block = f"<!-- metrics:start -->\n{metrics_markdown(payload)}\n<!-- metrics:end -->"
    MODEL_CARD.write_text(
        re.sub(r"<!-- metrics:start -->.*<!-- metrics:end -->", lambda _: block, text, flags=re.DOTALL)
    )
