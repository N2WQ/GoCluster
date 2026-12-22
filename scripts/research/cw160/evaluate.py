"""Score a cw160 replay (cmd/prop_loro -cw160) against the approved rules.

The rules are fixed here, before any result is read. Uncertainty comes from
2,000 paired resamples that draw 3-hour UTC blocks and receivers together.
Every "95%" is one-sided: low95 and high95 are the 5th and 95th percentiles.
Usage: evaluate.py ROWS.csv.gz OUT.json [--baseline-from DEV_ROWS.csv.gz]
"""
import argparse
import hashlib
import json
import math

import numpy as np
import polars as pl

REPS, SEED, BLOCK = 2000, 20261222, 10800
RANK = {"CLOSED": 0, "UNLIKELY": 1, "LOW": 2, "MEDIUM": 3, "HIGH": 4}
SIGMAS = (6, 8, 10, 20)
CANDIDATE = 10
TOO_HIGH = {"under_1000": .10, "1000_2999": .10, "dx": .12}
TWO_STEPS = .01
MIN_DAYS, MIN_RECEIVERS = 5, 20
RESERVED_FROM = 1797120000  # 2026-12-13T00:00:00Z


def rank(col):
    return np.array([RANK.get(v or "", -1) for v in col.to_list()])


def sun_elevation(unix, lat, lon):
    """Low-precision solar elevation (about 0.1 degree), enough for daylight groups."""
    d = unix / 86400.0 + 2440587.5 - 2451545.0
    g = np.deg2rad(357.529 + 0.98560028 * d)
    lam = np.deg2rad(280.459 + 0.98564736 * d + 1.915 * np.sin(g) + 0.020 * np.sin(2 * g))
    eps = np.deg2rad(23.439 - 0.00000036 * d)
    dec = np.arcsin(np.sin(eps) * np.sin(lam))
    ra = np.arctan2(np.cos(eps) * np.sin(lam), np.cos(lam))
    hour = np.deg2rad((280.46062 + 360.98564737 * d + lon) % 360) - ra
    la = np.deg2rad(lat)
    return np.rad2deg(np.arcsin(np.sin(la) * np.sin(dec) + np.cos(la) * np.cos(dec) * np.cos(hour)))


def load(path):
    x = pl.read_csv(path, infer_schema_length=100000)
    c = {n: x[n].to_numpy() for n in x.columns if x[n].dtype != pl.String}
    for n in ["observed", "today", "live", "noise_today", "noise_blend6"] + [f"blend{s}" for s in SIGMAS]:
        c[n] = rank(x[n])
    c["rx"] = np.unique(x["rx"].to_numpy(), return_inverse=True)[1]
    c["block"] = np.unique(c["unix"] // BLOCK, return_inverse=True)[1]
    c["day"] = c["unix"] // 86400
    c["source"] = x["source"].to_numpy()
    a = sun_elevation(c["unix"], c["rx_lat"], c["rx_lon"])
    b = sun_elevation(c["unix"], c["tx_lat"], c["tx_lon"])
    c["sun"] = np.maximum(a, b)
    c["light"] = np.select([np.minimum(a, b) > 0, c["sun"] > 0, c["sun"] > -6],
                           ["both_sunlit", "one_sunlit", "twilight"], "both_dark")
    return c


def design(c, q):
    sun = c["sun"][q]
    return np.column_stack([np.ones(q.sum()), c["km"][q] / 5000, (c["km"][q] / 5000) ** 2,
                            sun > 0, (sun > -6) & (sun <= 0), np.clip(sun, -60, 30) / 30])


def fit_logistic(X, y):
    w = np.zeros(X.shape[1])
    for _ in range(50):
        p = 1 / (1 + np.exp(-X @ w))
        step = np.linalg.solve((X * (p * (1 - p))[:, None]).T @ X + 1e-3 * np.eye(len(w)), X.T @ (y - p) - 1e-3 * w)
        w += step
        if np.abs(step).max() < 1e-8:
            break
    return w


def distance_sun(c, q, y, ref):
    """Fitted on other receiver groups, or only on development data when given."""
    X, out, fold = design(c, q), np.zeros(q.sum()), c["fold"][q]
    if ref is not None:
        return X @ fit_logistic(*ref)
    for f in np.unique(fold):
        out[fold == f] = X[fold == f] @ fit_logistic(X[fold != f], y[fold != f])
    return out


class AUC:
    """Weighted rank AUC at full precision; ties earn half credit."""

    def __init__(self, score, y):
        self.o = np.argsort(score, kind="stable")
        s = score[self.o]
        self.start = np.flatnonzero(np.r_[True, s[1:] != s[:-1]])
        self.y = y[self.o].astype(float)

    def __call__(self, w):
        w = w[self.o]
        pos = np.add.reduceat(w * self.y, self.start)
        neg = np.add.reduceat(w * (1 - self.y), self.start)
        below = np.cumsum(neg) - neg
        total = pos.sum() * neg.sum()
        return float((pos * (below + neg / 2)).sum() / total) if total > 0 else np.nan


class Resampler:
    def __init__(self, c):
        rng = np.random.default_rng(SEED)
        nb, nr = c["block"].max() + 1, c["rx"].max() + 1
        self.b = rng.multinomial(nb, np.full(nb, 1 / nb), REPS).astype(float)
        self.r = rng.multinomial(nr, np.full(nr, 1 / nr), REPS).astype(float)
        self.c = c

    def weights(self, q):
        b, r = self.c["block"][q], self.c["rx"][q]
        for i in range(REPS):
            yield self.b[i][b] * self.r[i][r]


def summary(point, reps):
    reps = np.asarray(reps, float)
    ok = reps[np.isfinite(reps)]
    lo, hi = (np.percentile(ok, [5, 95]) if len(ok) >= 0.95 * REPS else (np.nan, np.nan))
    return {"value": round(float(point), 5), "low95": round(float(lo), 5), "high95": round(float(hi), 5)}


def rates(c, rs, q, metrics):
    if not q.any():
        return {k: None for k in metrics}
    m = {k: v[q].astype(float) for k, v in metrics.items()}
    reps = {k: [] for k in m}
    for w in rs.weights(q):
        t = w.sum()
        for k, v in m.items():
            reps[k].append(w @ v / t if t > 0 else np.nan)
    return {k: summary(m[k].mean(), reps[k]) for k in m}


def aucs(c, rs, q, y, scores):
    """AUCs, and every blend's paired difference from each comparison."""
    f = {k: AUC(v, y) for k, v in scores.items()}
    one = np.ones(len(y))
    point = {k: g(one) for k, g in f.items()}
    reps = {k: [] for k in f}
    for w in rs.weights(q):
        for k, g in f.items():
            reps[k].append(g(w))
    out = {"auc": {k: summary(point[k], reps[k]) for k in f}, "difference": {}}
    for a in (k for k in f if k.startswith("blend")):
        out["difference"][a] = {b: summary(point[a] - point[b], np.subtract(reps[a], reps[b]))
                                for b in f if not b.startswith("blend")}
    return out


def scores_for(c, q, y, ref):
    s = {"today": c["today"][q].astype(float), "live": c["p50_db"][q], "distance": -c["km"][q],
         "distance_sun": distance_sun(c, q, y, ref), "sondaml": c["model_db"][q]}
    return s | {f"blend{k}": c[f"blend{k}_db"][q].astype(float) for k in SIGMAS}


def refs(path):
    if path is None:
        return None, None
    d = load(path)
    if d["unix"].max() >= RESERVED_FROM:
        raise SystemExit("--baseline-from must hold development rows only")
    base = (d["km"] >= 3000) & (d["blend_ok"] == 1)
    h = base & (d["heard"] == 1)
    e = base & (d["eligible"] == 1)
    return (design(d, h), (d["ft8_db"][h] >= -1).astype(float)), (design(d, e), d["heard"][e].astype(float))


def main():
    ap = argparse.ArgumentParser(allow_abbrev=False)
    ap.add_argument("rows")
    ap.add_argument("out")
    ap.add_argument("--baseline-from")
    a = ap.parse_args()
    path, out, ref = a.rows, a.out, a.baseline_from
    c = load(path)
    if c["unix"].max() >= RESERVED_FROM and ref is None:
        raise SystemExit("reserved data needs --baseline-from development rows")
    ref_strength, ref_silent = refs(ref)
    rs = Resampler(c)
    heard, dx, sparse = c["heard"] == 1, c["km"] >= 3000, c["blend_ok"] == 1
    p, obs = heard & dx & sparse, c["observed"]
    res = {"rows": path, "rows_sha256": sha256(path), "baseline_from": ref, "baseline_sha256": ref and sha256(ref),
           "first_unix": int(c["unix"].min()), "last_unix": int(c["unix"].max()), "counts": {
        "heard": int(heard.sum()), "heard_dx": int((heard & dx).sum()), "sparse_dx": int(p.sum()),
        "sparse_dx_receivers": len(np.unique(c["rx"][p])), "utc_days": len(np.unique(c["day"][p])),
        "blocks": len(np.unique(c["block"][p])), "blank_today": int((c["today"][p] < 0).sum()),
        "grid_derived": int((c["tx_grid_derived"][p] == 1).sum())}}
    if not p.any():
        res["verdict"] = verdict(res["counts"], {})
        json.dump(res, open(out, "w"), indent=1)
        return

    shown = {}
    for s in SIGMAS:
        z = c[f"blend{s}"]
        groups = {}
        for name, g in (("under_1000", c["km"] < 1000), ("1000_2999", (c["km"] >= 1000) & ~dx), ("dx", dx)):
            groups[name] = rates(c, rs, heard & sparse & g, {
                "too_high": z > obs, "two_steps_high": z > obs + 1, "within_one": np.abs(z - obs) <= 1,
                "within_one_minus_today": (np.abs(z - obs) <= 1) * 1. - ((np.abs(c["today"] - obs) <= 1) & (c["today"] >= 0)),
                "too_high_minus_live": (z > obs) * 1. - (c["live"] > obs), "medium_or_high": z >= 3})
        shown[s] = groups
    res["shown"] = shown
    res["promoted_per_dx"] = rates(c, rs, heard & dx, {str(s): (c["today"] < 3) & (c[f"blend{s}"] >= 3) for s in SIGMAS})
    # Boundary at MEDIUM: every shown DX rating, strong evidence included.
    res["high_signals_shown_medium_plus"] = rates(c, rs, heard & dx & (obs == 4), {
        "today": c["today"] >= 3, "blend6": c["blend6"] >= 3})
    res["tier_strength_db"] = {str(s): {t: [int((p & (c[f"blend{s}"] == r)).sum()),
        round(float(c["ft8_db"][p & (c[f"blend{s}"] == r)].mean()), 2) if (p & (c[f"blend{s}"] == r)).any() else None,
        round(float((obs[p & (c[f"blend{s}"] == r)] == 4).mean()), 3) if (p & (c[f"blend{s}"] == r)).any() else None]
        for t, r in RANK.items()} for s in SIGMAS}

    y = (c["ft8_db"][p] >= -1).astype(float)
    res["strength"] = aucs(c, rs, p, y, scores_for(c, p, y, ref_strength))
    q = dx & sparse & (c["eligible"] == 1)
    y = c["heard"][q].astype(float)
    res["silent"] = aucs(c, rs, q, y, scores_for(c, q, y, ref_silent)) | {
        "heard": int(y.sum()), "silent": int((1 - y).sum()),
        "silent_medium_or_high": {str(s): round(float((c[f"blend{s}"][q & ~heard] >= 3).mean()), 3) for s in SIGMAS}}
    res["slices_blend6"] = {}
    slices = {f"light_{k}": c["light"] == k for k in np.unique(c["light"])}
    slices |= {"receivers_1": c["receivers"] <= 1, "receivers_2_3": (c["receivers"] > 1) & (c["receivers"] <= 3),
               "receivers_4_plus": c["receivers"] > 3, "reported_grid": c["tx_grid_derived"] == 0,
               "mostly_cw": c["cw_units"] >= c["units"] / 2, "mostly_other_modes": c["cw_units"] < c["units"] / 2,
               "weak_signal": obs <= 2}
    for name, g in slices.items():
        k = p & g
        if k.sum():
            z = c["blend6"][k]
            res["slices_blend6"][name] = {"n": int(k.sum()), "too_high": round(float((z > obs[k]).mean()), 3),
                "within_one": round(float((np.abs(z - obs[k]) <= 1).mean()), 3),
                "today_within_one": round(float((np.abs(c["today"][k] - obs[k]) <= 1).mean()), 3),
                "medium_or_high": round(float((z >= 3).mean()), 3)}
    res["noise_10db"] = {"medium_or_high": round(float((c["noise_blend6"][p] >= 3).mean()), 3),
                         "today_medium_or_high": round(float((c["noise_today"][p] >= 3).mean()), 3)}
    res["rules"] = {str(s): rules(res, s) for s in SIGMAS}
    res["verdict"] = verdict(res["counts"], res["rules"][str(CANDIDATE)])
    json.dump(res, open(out, "w"), indent=1)


def sha256(path):
    with open(path, "rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def rules(r, s):
    """Each entry is [measured value passes, passes with 95% confidence].

    None means it could not be computed. "not_worse" rules hold a second entry
    that is true unless a loss is demonstrated.
    """
    k, shown = f"blend{s}", r["shown"][s]
    strength, silent = r["strength"]["difference"][k], r["silent"]["difference"][k]

    def judge(v, ok, bound):
        return [None if v is None or not math.isfinite(x) else bool(ok(x)) for x in
                ((v or {}).get("value", math.nan), (v or {}).get(bound, math.nan))]

    above = lambda v, t: judge(v, lambda x: x > t, "low95")
    dx = shown["dx"] or {}
    out = {"promoted_5_per_100": judge(r["promoted_per_dx"][str(s)], lambda x: x >= .05, "low95"),
           "within_one_beats_today": above(dx.get("within_one_minus_today"), 0),
           "strength_beats_today": above(strength["today"], 0),
           "strength_beats_constant": above(r["strength"]["auc"][k], .5),
           "strength_loss_vs_live_within_0.03": judge(strength["live"], lambda x: x >= -.03, "low95"),
           "fewer_overratings_than_live": judge(dx.get("too_high_minus_live"), lambda x: x < 0, "high95"),
           "silent_beats_chance": above(r["silent"]["auc"][k], .5),
           "silent_not_worse_than_today": judge(silent["today"], lambda x: x >= 0, "low95")}
    for b in ("distance", "distance_sun", "sondaml"):
        out[f"strength_beats_{b}"] = above(strength[b], 0)
        out[f"strength_not_worse_than_{b}"] = judge(strength[b], lambda x: x >= 0, "high95")
    for g, limit in TOO_HIGH.items():
        v = shown[g] or {}
        out[f"too_high_limit_{g}"] = judge(v.get("too_high"), lambda x: x <= limit, "high95")
        out[f"two_steps_limit_{g}"] = judge(v.get("two_steps_high"), lambda x: x <= TWO_STEPS, "high95")
    high, medium = (r["tier_strength_db"][str(s)][t][1] for t in ("HIGH", "MEDIUM"))
    out["high_stronger_than_medium"] = [None if high is None or medium is None else high > medium] * 2
    return out


CONFIDENT = ("within_one_beats_today", "strength_beats_today", "strength_beats_constant",
             "strength_loss_vs_live_within_0.03", "fewer_overratings_than_live", "silent_beats_chance",
             "silent_not_worse_than_today", "strength_not_worse_than_distance",
             "strength_not_worse_than_distance_sun", "strength_not_worse_than_sondaml")
MEASURED = tuple(f"{r}_limit_{g}" for r in ("too_high", "two_steps") for g in TOO_HIGH) + ("high_stronger_than_medium",)


def verdict(counts, rule):
    """The single qualification answer for the candidate spread."""
    if counts["utc_days"] < MIN_DAYS or counts["sparse_dx_receivers"] < MIN_RECEIVERS:
        return {"spread": CANDIDATE, "result": "inconclusive", "reason": "too few days or receivers"}
    missing = [k for k in CONFIDENT + MEASURED if None in rule[k]]
    failed = [k for k in CONFIDENT if rule[k][1] is False] + [k for k in MEASURED if rule[k][0] is False]
    return {"spread": CANDIDATE, "result": "fail" if failed else "inconclusive" if missing else "pass",
            "failed": failed, "not_computable": missing,
            "warnings": [k for k in MEASURED if rule[k][0] and rule[k][1] is False]}


if __name__ == "__main__":
    main()
