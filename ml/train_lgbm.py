"""노트북 학습: PC Spark가 만든 학습셋(Parquet)으로 B0·B1·로지스틱·LightGBM을 재고 시간을 나눠 잰다.

나누기(train/val/test)는 학습셋에 적힌 그대로 쓴다. 빈 값은 train 중앙값으로 채운다.
LightGBM은 val로 멈출 회차를 정하고(early stopping) test는 마지막에 한 번만 본다.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import lightgbm as lgb  # noqa: E402
import metrics as mt  # noqa: E402
import numpy as np  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402
from sklearn.linear_model import LogisticRegression  # noqa: E402
from sklearn.preprocessing import StandardScaler  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", required=True, help="학습셋 폴더(manifest.json, parquet/)")
    ap.add_argument("--threads", type=int, default=8)
    ap.add_argument("--rounds", type=int, default=0, help="0이면 val로 멈춤, 아니면 그 회차 고정")
    ap.add_argument("--tag", default="", help="결과 파일 이름 뒤에 붙임")
    a = ap.parse_args()
    t_all = time.time()
    man = json.load(open(os.path.join(a.data, "manifest.json"), encoding="utf-8"))
    cols = man["feature_columns"]

    t = time.time()
    tab = pq.read_table(os.path.join(a.data, "parquet"))
    read_s = time.time() - t

    t = time.time()
    split = np.array(tab.column("split").to_pylist())
    y = np.array(tab.column("label").to_pylist(), dtype=np.int8)
    X = np.column_stack(
        [np.array(tab.column(c).to_pylist(), dtype=np.float64) for c in cols]
    )  # None → nan
    tr, va, te = (split == s for s in ("train", "val", "test"))
    med = np.nanmedian(X[tr], axis=0)
    med = np.where(np.isnan(med), 0.0, med)
    Xf = np.where(np.isnan(X), med, X)
    prep_s = time.time() - t

    res: dict = {
        "dataset_version": man["dataset_version"],
        "rows": {"train": int(tr.sum()), "val": int(va.sum()), "test": int(te.sum())},
        "threads": a.threads,
        "timing_s": {"read": round(read_s, 2), "prep": round(prep_s, 2)},
    }
    base = float(y[tr].mean())
    scores: dict[str, dict[str, np.ndarray]] = {"val": {}, "test": {}}

    for part, m in (("val", va), ("test", te)):
        scores[part]["B0"] = np.full(m.sum(), base)
        scores[part]["B1_vol_ratio_60"] = Xf[m][:, cols.index("vol_ratio_60")]

    t = time.time()
    sc = StandardScaler().fit(Xf[tr])
    lr = LogisticRegression(class_weight="balanced", max_iter=2000, C=1.0)
    lr.fit(sc.transform(Xf[tr]), y[tr])
    res["timing_s"]["train_logistic"] = round(time.time() - t, 2)

    t = time.time()
    gbm = lgb.LGBMClassifier(
        n_estimators=a.rounds or 2000,
        learning_rate=0.03,
        num_leaves=31,
        min_child_samples=100,
        subsample=0.8,
        subsample_freq=1,
        colsample_bytree=0.8,
        n_jobs=a.threads,
        random_state=7,
        verbose=-1,
    )
    if a.rounds:  # 회차 고정(Spark GBT처럼 val을 보지 않음)
        gbm.fit(Xf[tr], y[tr])
    else:
        gbm.fit(
            Xf[tr],
            y[tr],
            eval_set=[(Xf[va], y[va])],
            eval_metric="average_precision",
            callbacks=[lgb.early_stopping(100, verbose=False)],
        )
    res["timing_s"]["train_lightgbm"] = round(time.time() - t, 2)
    res["lightgbm_rounds"] = a.rounds or "early_stopping"
    res["lightgbm_best_iteration"] = int(gbm.best_iteration_ or gbm.n_estimators)

    t = time.time()
    for part, m in (("val", va), ("test", te)):
        scores[part]["M1_logistic"] = lr.predict_proba(sc.transform(Xf[m]))[:, 1]
        scores[part]["M2_lightgbm"] = gbm.predict_proba(Xf[m])[:, 1]
    res["timing_s"]["predict"] = round(time.time() - t, 2)

    t = time.time()
    for part, m in (("val", va), ("test", te)):
        yy = y[m].tolist()
        res[part] = {
            "positive_rate": round(float(np.mean(yy)), 4),
            "pr_auc": {
                k: round(mt.average_precision(yy, v.tolist()), 4) for k, v in scores[part].items()
            },
            "brier": {
                k: round(mt.brier(yy, v.tolist()), 4)
                for k, v in scores[part].items()
                if k != "B1_vol_ratio_60"
            },
        }
    res["test"]["calibration_lightgbm"] = mt.calibration(
        y[te].tolist(), scores["test"]["M2_lightgbm"].tolist()
    )
    imp = gbm.booster_.feature_importance(importance_type="gain")
    total = float(imp.sum()) or 1.0
    res["lightgbm_top_features"] = sorted(
        ((c, round(float(v) / total, 4)) for c, v in zip(cols, imp)), key=lambda x: -x[1]
    )[:8]
    res["timing_s"]["evaluate"] = round(time.time() - t, 2)
    res["timing_s"]["total"] = round(time.time() - t_all, 2)
    with open(os.path.join(a.data, f"lgbm_result{a.tag}.json"), "w", encoding="utf-8") as f:
        json.dump(res, f, ensure_ascii=False, indent=1)
    print("RESULT", json.dumps(res, ensure_ascii=False), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
