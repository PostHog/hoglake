"""Render charts and a summary table from a results directory.

    python report.py RESULTS_DIR

Writes charts/*.png and summary.json into RESULTS_DIR. Every plotted
number comes from the rung, dropped, maintenance and memory JSONL files.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

ENGINES = {
    "ducklake-release": {"label": "DuckLake 2.0 release", "color": "#d95f02", "marker": "o"},
    "ducklake-main": {"label": "DuckLake main (c482d51)", "color": "#e6ab02", "marker": "s"},
    "hoglake": {"label": "Hoglake", "color": "#7570b3", "marker": "^"},
}


def read(path: Path) -> list[dict]:
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines() if line.strip()]


def style(ax, title: str, ylabel: str, xlabel: str = "Tables in catalog (live + dropped)") -> None:
    ax.set_title(title, fontsize=12, loc="left", fontweight="bold")
    ax.set_xlabel(xlabel)
    ax.set_ylabel(ylabel)
    ax.grid(True, which="both", alpha=0.25)
    ax.spines[["top", "right"]].set_visible(False)


def rungs_chart(out: Path, rungs: dict[str, list[dict]], key, title: str, ylabel: str, name: str, *, logy=True, band=None):
    fig, ax = plt.subplots(figsize=(8, 5))
    for engine, rows in rungs.items():
        if not rows:
            continue
        meta = ENGINES[engine]
        xs = [r["rung"] for r in rows]
        ys = [key(r) for r in rows]
        ax.plot(xs, ys, marker=meta["marker"], color=meta["color"], label=meta["label"], linewidth=2)
        if band:
            lo = [band(r)[0] for r in rows]
            hi = [band(r)[1] for r in rows]
            ax.fill_between(xs, lo, hi, color=meta["color"], alpha=0.12)
    ax.set_xscale("log")
    if logy:
        ax.set_yscale("log")
    xt = sorted({r["rung"] for rows in rungs.values() for r in rows})
    ax.set_xticks(xt, [f"{x // 1000}K" for x in xt])
    style(ax, title, ylabel)
    ax.legend(frameon=False, fontsize=9)
    fig.tight_layout()
    fig.savefig(out / "charts" / name, dpi=150)
    plt.close(fig)


def models_chart(out: Path, rungs: dict[str, list[dict]]):
    engines = [e for e in ENGINES if rungs.get(e)]
    xt = sorted({r["rung"] for e in engines for r in rungs[e]})
    width = 0.8 / max(1, len(engines))
    fig, ax = plt.subplots(figsize=(8, 5))
    for i, engine in enumerate(engines):
        by_rung = {r["rung"]: r["model_publish_under_writes"] for r in rungs[engine]}
        xs, ys = [], []
        for j, x in enumerate(xt):
            if x in by_rung:
                m = by_rung[x]
                xs.append(j + (i - (len(engines) - 1) / 2) * width)
                ys.append(100 * m["models_published"] / m["models_scheduled"])
        ax.bar(xs, ys, width=width, color=ENGINES[engine]["color"], label=ENGINES[engine]["label"])
        # a measured zero has no bar; label it so it does not read as "not measured"
        for x, y in zip(xs, ys):
            if y == 0:
                ax.text(x, 1.5, "0", ha="center", va="bottom", fontsize=9, fontweight="bold",
                        color=ENGINES[engine]["color"])
    ax.set_xticks(range(len(xt)), [f"{x // 1000}K" for x in xt])
    ax.set_ylim(0, 120)
    style(ax, "Model rebuilds published while a writer commits every second",
          "Scheduled models published (%)")
    ax.legend(frameon=False, fontsize=9, loc="upper left", ncol=len(engines))
    fig.tight_layout()
    fig.savefig(out / "charts" / "2-models-published.png", dpi=150)
    plt.close(fig)


def dropped_chart(out: Path):
    fig, ax = plt.subplots(figsize=(8, 5))
    any_rows = False
    for engine, meta in ENGINES.items():
        rows = read(out / f"{engine}.dropped.jsonl")
        acc = [r for r in rows if r["phase"] == "accumulate"]
        after = [r for r in rows if r["phase"] == "after_expiry"]
        if not acc:
            continue
        any_rows = True
        xs = [r["dropped_tables"] for r in acc]
        ys = [r["commit_latency"]["p50_ms"] for r in acc]
        ax.plot(xs, ys, marker=meta["marker"], color=meta["color"], label=meta["label"], linewidth=2)
        if after:
            ax.scatter([after[-1]["dropped_tables"]], [after[-1]["commit_latency"]["p50_ms"]], s=140,
                       facecolors="none", edgecolors=meta["color"], linewidths=2)
    if not any_rows:
        plt.close(fig)
        return
    style(ax, "Commit time as dropped tables accumulate (1K live tables)", "Commit p50 (ms)",
          "Dropped tables in history")
    ax.text(0.99, 0.02, "open circle = after expiry + cleanup", transform=ax.transAxes, ha="right", fontsize=8,
            color="#555")
    ax.legend(frameon=False, fontsize=9)
    fig.tight_layout()
    fig.savefig(out / "charts" / "3-dropped-tables.png", dpi=150)
    plt.close(fig)


def maintenance_chart(out: Path):
    rows = {e: read(out / f"{e}.maintenance.jsonl") for e in ENGINES}
    rows = {e: r[-1] for e, r in rows.items() if r}
    if not rows:
        return
    fig, ax = plt.subplots(figsize=(8, 5))
    labels, idle, busy, colors = [], [], [], []
    for engine, r in rows.items():
        labels.append(ENGINES[engine]["label"].replace(", ", ",\n"))
        idle.append(r["idle"]["p99_ms"])
        busy.append(r["during_maintenance"]["p99_ms"])
        colors.append(ENGINES[engine]["color"])
    xs = range(len(labels))
    ax.bar([x - 0.2 for x in xs], idle, width=0.38, color=colors, alpha=0.45, label="idle")
    ax.bar([x + 0.2 for x in xs], busy, width=0.38, color=colors, label="during compaction + expiry + cleanup")
    ax.set_xticks(list(xs), labels, fontsize=8)
    style(ax, "Writer commit p99 while maintenance runs", "Commit p99 (ms)", "")
    ax.legend(frameon=False, fontsize=9)
    fig.tight_layout()
    fig.savefig(out / "charts" / "5-writes-during-maintenance.png", dpi=150)
    plt.close(fig)


def memory_chart(out: Path):
    fig, ax = plt.subplots(figsize=(8, 5))
    drew = False
    for engine, meta in ENGINES.items():
        rows = read(out / f"{engine}.memory.jsonl")
        if not rows:
            continue
        series = rows[-1]["rss_series"]
        ax.plot([p["t"] / 60 for p in series], [p["rss_mb"] for p in series], color=meta["color"],
                label=meta["label"], linewidth=2)
        drew = True
    if not drew:
        plt.close(fig)
        return
    style(ax, "Long-lived writer memory while another session churns schemas", "Writer RSS (MB)", "Minutes")
    ax.legend(frameon=False, fontsize=9)
    fig.tight_layout()
    fig.savefig(out / "charts" / "6-writer-memory.png", dpi=150)
    plt.close(fig)


def summary(out: Path, rungs: dict[str, list[dict]]) -> dict:
    result = {}
    for engine, rows in rungs.items():
        result[engine] = [
            {
                "rung": r["rung"],
                "build_s": r["grow"]["build_s"],
                "commit_p50_ms": r["commit_latency"]["p50_ms"],
                "commit_p95_ms": r["commit_latency"]["p95_ms"],
                "commit_errors": r["commit_latency"]["errors"],
                "first_query_p50_ms": r["connect_first_query"]["total"]["p50_ms"],
                "models_published": r["model_publish_under_writes"]["models_published"],
                "models_scheduled": r["model_publish_under_writes"]["models_scheduled"],
                "models_published_tuned_retry": (r.get("model_publish_under_writes_tuned") or {}).get("models_published"),
                "writer_errors": r["model_publish_under_writes"]["writes"]["errors"],
                "pg_rows_per_commit": round(r["commit_latency"]["pg"]["statements"]["rows"] / max(1, r["commit_latency"]["n"] + 40)),
                "pg_ms_per_commit": round(r["commit_latency"]["pg"]["statements"]["exec_ms"] / max(1, r["commit_latency"]["n"] + 40), 1),
                "catalog_rows": r["catalog_rows"],
            }
            for r in rows
        ]
    return result


def main() -> None:
    out = Path(sys.argv[1]).resolve()
    (out / "charts").mkdir(exist_ok=True)
    rungs = {engine: read(out / f"{engine}.rungs.jsonl") for engine in ENGINES}
    rungs_chart(out, rungs, lambda r: r["commit_latency"]["p50_ms"],
                "Time to commit one 1,000-row append, by catalog size", "Commit p50 (ms, log scale)",
                "1-commit-latency.png",
                band=lambda r: (r["commit_latency"]["p50_ms"], r["commit_latency"]["p95_ms"]))
    rungs_chart(out, rungs, lambda r: r["connect_first_query"]["total"]["p50_ms"] / 1000,
                "New session: attach and run a first query, by catalog size", "Seconds (p50, log scale)",
                "4-first-query.png")
    rungs_chart(out, rungs, lambda r: r["commit_latency"]["pg"]["statements"]["rows"] / (r["commit_latency"]["n"] + 40),
                "Catalog rows Postgres returns per commit", "Rows per commit (log scale)",
                "1b-catalog-rows-per-commit.png")
    models_chart(out, rungs)
    dropped_chart(out)
    maintenance_chart(out)
    memory_chart(out)
    (out / "summary.json").write_text(json.dumps(summary(out, rungs), indent=2))
    print(f"wrote {out / 'charts'} and summary.json")


if __name__ == "__main__":
    main()
