"""
analysis.py  —  reads the GOLD marts produced by pipeline.py and creates
summary CSVs + charts for BI / reporting. Uses pandas (no Spark needed) so it is
quick to run after the pipeline.

Outputs (to ./outputs):
  summary_journey_stats.csv
  chart_journeys_by_mode.png
  chart_peak_vs_offpeak.png
  chart_top_stations.png
  chart_daily_patronage.png
"""
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from pathlib import Path

BASE = Path(__file__).resolve().parent.parent
GOLD = BASE / "data" / "lake" / "gold"
OUT = BASE / "outputs"
OUT.mkdir(exist_ok=True)

stats = pd.read_parquet(GOLD / "journey_stats_by_mode").sort_values("journeys", ascending=False)
stats.to_csv(OUT / "summary_journey_stats.csv", index=False)

stations = pd.read_parquet(GOLD / "station_patronage").sort_values("boardings", ascending=False)
peak = pd.read_parquet(GOLD / "peak_vs_offpeak")
daily = pd.read_parquet(GOLD / "daily_patronage_by_mode")

# 1) journeys by mode
fig, ax = plt.subplots(figsize=(8, 5))
ax.bar(stats["mode"], stats["journeys"], color="#00467f")
ax.set_title("Completed journeys by mode (NSW Opal, illustrative)")
ax.set_ylabel("Journeys")
fig.tight_layout(); fig.savefig(OUT / "chart_journeys_by_mode.png", dpi=130)

# 2) peak vs off-peak
piv = peak.pivot_table(index="mode", columns="is_peak", values="journeys", fill_value=0)
piv.columns = ["Off-peak" if c is False else "Peak" for c in piv.columns]
fig, ax = plt.subplots(figsize=(8, 5))
piv.plot(kind="bar", stacked=True, ax=ax, color=["#7fb3d5", "#00467f"])
ax.set_title("Peak vs off-peak journeys by mode")
ax.set_ylabel("Journeys"); plt.xticks(rotation=0)
fig.tight_layout(); fig.savefig(OUT / "chart_peak_vs_offpeak.png", dpi=130)

# 3) top 10 boarding stations
top = stations.head(10).iloc[::-1]
fig, ax = plt.subplots(figsize=(9, 5))
ax.barh(top["board_name"], top["boardings"], color="#00467f")
ax.set_title("Top 10 boarding stations/stops")
ax.set_xlabel("Boardings")
fig.tight_layout(); fig.savefig(OUT / "chart_top_stations.png", dpi=130)

# 4) daily total patronage trend
dt = daily.groupby("journey_date")["journeys"].sum().sort_index()
fig, ax = plt.subplots(figsize=(10, 4.5))
ax.plot(pd.to_datetime(dt.index), dt.values, marker="o", color="#00467f")
ax.set_title("Daily total journeys")
ax.set_ylabel("Journeys"); plt.xticks(rotation=45, ha="right")
fig.tight_layout(); fig.savefig(OUT / "chart_daily_patronage.png", dpi=130)

print("Wrote summary + 4 charts to", OUT)
print("\nJourney stats by mode:")
print(stats.to_string(index=False))
print("\nTop 5 boarding stations:")
print(stations.head(5)[["board_name", "mode", "boardings"]].to_string(index=False))
print(f"\nPeak share overall: "
      f"{100*peak[peak.is_peak].journeys.sum()/peak.journeys.sum():.1f}%")
