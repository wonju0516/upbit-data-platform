"""노트북 walk-forward 평가(05 5.1절, RULES 6절): 하루씩 밀며 학습·시험하고 평균±편차를 낸다.

학습셋(Parquet)의 split 칸은 쓰지 않는다. 회차마다 train 구간으로 마켓별 기준값을 다시 구해 라벨을
다시 매긴다(05 5.1절). 제외 구간(plan.EXCLUDE_WINDOWS)은 train·시험 모두에서 뺀다.
피처 묶음: F0 원래 피처, F1 = F0 + 마켓별 정규화(그 회차 train의 마켓 중앙값으로 나눔),
F2 = F1 + 마켓 범주.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import UTC, datetime

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import lightgbm as lgb  # noqa: E402
import metrics as mt  # noqa: E402
import numpy as np  # noqa: E402
import plan  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402
from sklearn.metrics import average_precision_score, brier_score_loss, roc_auc_score  # noqa: E402

# 마켓별 중앙값으로 나누는 칸. 학습셋에 있는 칸만 씀(v2 칸 포함)
SCALE = ("rv_15m", "range_1m", "spread_bps_avg", "ret_1m", "ret_5m", "ret_15m",
         "rv_5m", "rv_60m", "range_5m", "range_15m", "spread_bps_max")  # fmt: skip
MIN_TEST_ROWS = 500


def score(y, s, prob):
    o = np.argsort(-s, kind="stable")
    r = {
        "pr_auc": float(average_precision_score(y, s)),
        "roc_auc": float(roc_auc_score(y, s)),
        "base": float(y.mean()),
        "prec_top1": float(y[o[: max(1, len(s) // 100)]].mean()),
        "prec_top5": float(y[o[: max(1, len(s) // 20)]].mean()),
    }
    r["pr_lift"] = mt.pr_lift(r["pr_auc"], r["base"])
    if prob:
        r["brier"] = float(brier_score_loss(y, s))
    return r


def gbm(rounds, threads, **over):
    kw = dict(
        n_estimators=rounds, learning_rate=0.03, num_leaves=31, min_child_samples=100,
        subsample=0.8, subsample_freq=1, colsample_bytree=0.8, n_jobs=threads,
        random_state=7, verbose=-1,
    )  # fmt: skip
    kw.update(over)
    return lgb.LGBMClassifier(**kw)


def other_models(threads):
    """05 5절 M1(로지스틱, 표준화·클래스 균형)과 표 데이터용 트리 모델들. 설정은 고정."""
    from sklearn.ensemble import (
        ExtraTreesClassifier,
        HistGradientBoostingClassifier,
        RandomForestClassifier,
    )
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import make_pipeline
    from sklearn.preprocessing import StandardScaler

    return {
        "M1_logistic": make_pipeline(
            StandardScaler(), LogisticRegression(class_weight="balanced", max_iter=2000)
        ),
        "HGB": HistGradientBoostingClassifier(
            max_iter=300, learning_rate=0.05, max_leaf_nodes=15, min_samples_leaf=100,
            random_state=7,
        ),
        "RF": RandomForestClassifier(
            n_estimators=300, min_samples_leaf=50, max_features="sqrt", n_jobs=threads,
            random_state=7,
        ),
        "ExtraTrees": ExtraTreesClassifier(
            n_estimators=300, min_samples_leaf=50, max_features="sqrt", n_jobs=threads,
            random_state=7,
        ),
    }  # fmt: skip


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", required=True)
    ap.add_argument("--min-train-days", type=int, default=3)
    ap.add_argument("--rounds", type=int, default=60)
    ap.add_argument("--threads", type=int, default=8)
    ap.add_argument(
        "--final", action="store_true", help="정식 데이터 lockbox 날까지 시험(최종 한 번만)"
    )
    ap.add_argument("--tag", default="")
    ap.add_argument(
        "--drop-stable", action="store_true", help="스테이블코인을 뺌(plan.STABLECOINS)"
    )
    ap.add_argument("--search", action="store_true", help="F1로 plan.SEARCH_GRID 탐색")
    ap.add_argument(
        "--fold-top",
        type=int,
        default=0,
        help="회차마다 그 학습 기간 거래대금 상위 N(+BTC)만 씀(학습셋에 notional_1m 필요)",
    )
    ap.add_argument(
        "--models", action="store_true", help="F1로 다른 모델 비교(로지스틱·HGB·RF·ExtraTrees)"
    )
    a = ap.parse_args()
    t_all = time.time()
    man = json.load(open(os.path.join(a.data, "manifest.json"), encoding="utf-8"))
    cols = man["feature_columns"]
    q = plan.label_quantile(man["label_rule"])
    tab = pq.read_table(os.path.join(a.data, "parquet"))
    mk = np.array(tab.column("market").to_pylist())
    ts = tab.column("minute_start").to_pylist()
    ts = [t.replace(tzinfo=UTC) if t.tzinfo is None else t for t in ts]
    fr = np.array(tab.column("future_range").to_pylist(), dtype=float)
    if a.fold_top and "notional_1m" not in tab.column_names:
        raise SystemExit("--fold-top에는 notional_1m 칸이 있는 학습셋이 필요합니다")
    notional = (
        np.nan_to_num(np.array(tab.column("notional_1m").to_pylist(), dtype=float))
        if a.fold_top
        else None
    )
    X = np.column_stack([np.array(tab.column(c).to_pylist(), dtype=float) for c in cols])

    keep = np.array([not plan.excluded(t) for t in ts])
    if a.drop_stable:
        keep &= ~np.isin(mk, plan.STABLECOINS)
    if a.search:
        plan.check_grid(plan.SEARCH_GRID)
    day = np.array([t.date() for t in ts])
    lockbox = plan.LOCKBOX_DAYS if man.get("period_kind") == "official" else 0
    folds = plan.walk_forward_folds(list(day[keep]), a.min_train_days, lockbox, a.final)
    markets = sorted(set(mk))
    mcode = np.array([markets.index(m) for m in mk], dtype=float)

    out = {
        "dataset_version": man["dataset_version"],
        "exploratory": man.get("period_kind") != "official",
        "excluded_rows": int((~keep).sum()),
        "exclude_windows": [
            [s.isoformat(), e.isoformat(), why] for s, e, why in plan.EXCLUDE_WINDOWS
        ],
        "label_quantile": q,
        "rounds": a.rounds,
        "drop_stable": a.drop_stable,
        "search_grid": list(plan.SEARCH_GRID) if a.search else None,
        "models_mode": a.models,
        "fold_top": a.fold_top,
        "folds": [],
    }
    for train_days, test_day in folds:
        tr = keep & (day < test_day) & np.array([plan.in_train(t, test_day) for t in ts])
        te = keep & (day == test_day)
        fold_markets = None
        if a.fold_top:  # 시험 날 정보가 마켓 고르기에 섞이지 않게 회차의 학습 구간만 씀
            byn = {m: float(notional[tr & (mk == m)].sum()) for m in markets}
            fold_markets = plan.pick_markets(byn, a.fold_top, "KRW-BTC")
            inm = np.isin(mk, fold_markets)
            tr &= inm
            te &= inm
        th = {
            m: float(np.percentile(fr[tr & (mk == m)], q * 100))
            for m in markets
            if (tr & (mk == m)).any()
        }
        thv = np.array([th.get(m, np.nan) for m in mk])
        te &= ~np.isnan(thv)
        y = ((fr > 0) & (fr >= thv)).astype(int)
        if te.sum() < MIN_TEST_ROWS or y[te].sum() == 0 or y[tr].sum() == 0:
            out["folds"].append({"test_day": str(test_day), "skipped": int(te.sum())})
            continue
        med = np.nanmedian(X[tr], axis=0)
        med = np.where(np.isnan(med), 0.0, med)
        X0 = np.where(np.isnan(X), med, X)
        norm = []
        for c in [c for c in SCALE if c in cols]:
            j = cols.index(c)
            scale = np.ones(len(mk))
            for m in markets:
                v = np.abs(X0[tr & (mk == m), j])
                s = float(np.median(v)) if v.size else 0.0
                scale[mk == m] = s if s > 0 else 1.0
            norm.append(X0[:, j] / scale)
        X1 = np.column_stack([X0, *norm])
        X2 = np.column_stack([X1, mcode])
        res = {
            "test_day": str(test_day),
            "train_days": len(train_days),
            "markets": fold_markets,
            "rows": {"train": int(tr.sum()), "test": int(te.sum())},
            "pos": {"train": float(y[tr].mean()), "test": float(y[te].mean())},
            "models": {},
        }
        M = res["models"]
        M["B0"] = score(y[te], np.full(te.sum(), y[tr].mean()), True)
        M["B1_vol_ratio_60"] = score(y[te], X0[te, cols.index("vol_ratio_60")], False)
        M["R_range_1m"] = score(y[te], X0[te, cols.index("range_1m")], False)
        scaled = [c for c in SCALE if c in cols]
        M["R_range_1m_norm"] = score(y[te], X1[te, len(cols) + scaled.index("range_1m")], False)
        if a.models:
            for name, mdl in other_models(a.threads).items():
                t = time.time()
                mdl.fit(X1[tr], y[tr])
                M[name] = score(y[te], mdl.predict_proba(X1[te])[:, 1], True)
                M[name]["train_s"] = round(time.time() - t, 2)
            t = time.time()
            g = gbm(a.rounds, a.threads, **plan.SEARCH_GRID[11])
            g.fit(X1[tr], y[tr])
            M["LGBM_S11"] = score(y[te], g.predict_proba(X1[te])[:, 1], True)
            M["LGBM_S11"]["train_s"] = round(time.time() - t, 2)
            out["folds"].append(res)
            continue
        if a.search:
            for i, over in enumerate(plan.SEARCH_GRID):
                t = time.time()
                g = gbm(a.rounds, a.threads, **over)
                g.fit(X1[tr], y[tr])
                M[f"S{i:02d}"] = score(y[te], g.predict_proba(X1[te])[:, 1], True)
                M[f"S{i:02d}"]["train_s"] = round(time.time() - t, 2)
            out["folds"].append(res)
            continue
        for name, XX, cat in (("F0", X0, None), ("F1", X1, None), ("F2", X2, [X2.shape[1] - 1])):
            t = time.time()
            g = gbm(a.rounds, a.threads)
            g.fit(XX[tr], y[tr], categorical_feature=cat if cat else "auto")
            M[f"LGBM_{name}"] = score(y[te], g.predict_proba(XX[te])[:, 1], True)
            M[f"LGBM_{name}"]["train_s"] = round(time.time() - t, 2)
        out["folds"].append(res)

    done = [f for f in out["folds"] if "models" in f]
    summary = {}
    for name in done[0]["models"] if done else []:
        for k in ("pr_auc", "pr_lift", "roc_auc", "prec_top1", "prec_top5", "base", "brier"):
            vals = [f["models"][name][k] for f in done if k in f["models"][name]]
            if vals:
                summary.setdefault(name, {})[k] = [
                    round(float(np.mean(vals)), 4),
                    round(float(np.std(vals)), 4),
                ]
    out["summary_mean_std"] = summary
    out["n_folds"] = len(done)
    out["total_s"] = round(time.time() - t_all, 1)
    out["finished_at"] = datetime.now(UTC).isoformat()
    with open(os.path.join(a.data, f"wf_result{a.tag}.json"), "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)
    print("RESULT", json.dumps(out, ensure_ascii=False), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
