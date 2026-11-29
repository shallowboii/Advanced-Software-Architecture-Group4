import numpy as np
import pandas as pd
from math import comb
from scipy import stats

# -- Config --
ALPHA = 0.05
N_COMPARISONS = 3                      # one per batch size
ALPHA_ADJ = ALPHA / N_COMPARISONS      # Bonferroni

# Plant matching the schedulers
PLANT = {
    "mashing":      (1, 2),
    "lautering":    (1, 2),
    "boiling":      (1, 1),
    "whirlpooling": (1, 1),
    "tanks":        (24, 336),
    "filtering":    (1, 2),
}

# -- load data --
raw = pd.read_csv("runs.csv")
bad = raw[raw.failed == 1]
if len(bad):
    print(f"WARNING: {len(bad)} failed/excluded run(s):")
    print(bad.to_string(index=False), "\n")

df = raw[raw.failed == 0].copy()
df["time_h"] = df["makespan_h"]
for name, (count, dur) in PLANT.items():
    df[f"util_{name}"] = df["n"] * dur / (count * df["time_h"])


def cohens_d(a, b):
    sp = np.sqrt((a.var(ddof=1) + b.var(ddof=1)) / 2)
    return (a.mean() - b.mean()) / sp if sp > 0 else np.nan


def boot_ci(a, b, reps=10_000, seed=0):
    rng = np.random.default_rng(seed)
    diffs = [rng.choice(a, len(a)).mean() - rng.choice(b, len(b)).mean()
             for _ in range(reps)]
    return np.percentile(diffs, [2.5, 97.5])


def compare(star, greedy, metric, alternative):
    mw = stats.mannwhitneyu(star, greedy, alternative=alternative)
    with np.errstate(all="ignore"):
        wt = stats.ttest_ind(star, greedy, equal_var=False, alternative=alternative)
    lo, hi = boot_ci(star.to_numpy(), greedy.to_numpy())
    return {
        "metric": metric,
        "n_star": len(star), "n_greedy": len(greedy),
        "mean_star": star.mean(), "mean_greedy": greedy.mean(),
        "min_star": star.min(), "max_star": star.max(),
        "min_greedy": greedy.min(), "max_greedy": greedy.max(),
        "sd_star": star.std(ddof=1), "sd_greedy": greedy.std(ddof=1),
        "diff": star.mean() - greedy.mean(),
        "ci95_low": lo, "ci95_high": hi,
        "cohens_d": cohens_d(star, greedy),
        "p_mannwhitney": mw.pvalue,
        "p_welch": wt.pvalue,
        "significant_adj": mw.pvalue < ALPHA_ADJ,
    }


# --- tests per batch size --
rows = []
for n, g in df.groupby("n"):
    star, greedy = g[g.sched == "star"], g[g.sched == "greedy"]
    if len(star) < 2 or len(greedy) < 2:
        print(f"n={n}: not enough successful runs, skipped")
        continue
    # Test 1: production time/throughput
    rows.append({"n": n, **compare(star.time_h, greedy.time_h, "time_h", "less")})
    # Test 2: utilization per machine type 
    for name in PLANT:
        col = f"util_{name}"
        rows.append({"n": n, **compare(star[col], greedy[col], col, "greater")})

res = pd.DataFrame(rows)
res.to_csv("results.csv", index=False)

# -- print results --
print(f"alpha = {ALPHA}, Bonferroni-adjusted = {ALPHA_ADJ:.4f} (3 batch sizes)\n")
for n, g in res.groupby("n"):
    t = g[g.metric == "time_h"].iloc[0]
    print(f"===== {int(n)} batches =====")
    print(f"Production time (h): star {t.mean_star:.1f} (sd {t.sd_star:.2f}, "
          f"range {t.min_star:.0f}-{t.max_star:.0f}) | greedy {t.mean_greedy:.1f} "
          f"(sd {t.sd_greedy:.2f}, range {t.min_greedy:.0f}-{t.max_greedy:.0f})")
    print(f"  diff = {t['diff']:.1f} h, 95% CI [{t.ci95_low:.1f}, {t.ci95_high:.1f}], "
          f"d = {t.cohens_d:.2f}")
    print(f"  p (Mann-Whitney) = {t.p_mannwhitney:.5f}, p (Welch) = {t.p_welch:.5f}, "
          f"significant after Bonferroni: {bool(t.significant_adj)}")
    print("  Utilization (%):")
    print(f"    {'machine':<14}{'star':>8}{'greedy':>8}{'diff (pp)':>11}")
    for name in PLANT:
        u = g[g.metric == f"util_{name}"].iloc[0]
        print(f"    {name:<14}{100*u.mean_star:8.2f}{100*u.mean_greedy:8.2f}"
              f"{100*u['diff']:11.2f}")
    print()

print("Smallest possible Mann-Whitney p for run counts:")
for n, g in df.groupby("n"):
    a, b = (g.sched == "star").sum(), (g.sched == "greedy").sum()
    print(f"  n={n}: {a} vs {b} runs -> {1 / comb(a + b, a):.5f}")