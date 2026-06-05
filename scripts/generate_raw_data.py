"""
generate_raw_data.py
--------------------
Builds the RAW (bronze-source) data for the NSW Opal transport lakehouse:
card tap-on / tap-off events across the Sydney public-transport network, plus a
station reference table. Deliberately includes realistic messiness (duplicate
taps, a few unmatched/incomplete journeys, missing fares) so the Silver layer has
genuine cleaning and sessionisation work to do.

Writes:
  data/raw/opal_taps.csv     event-level tap data (the large input dataset)
  data/raw/stations.csv      station / stop reference

DATA HONESTY NOTE: simulated, illustrative only. Station names, modes and lines
are anchored to the real Sydney network so the data is realistic; card IDs, taps,
times and fares are synthetic. Structure mirrors how Opal tap data is described in
Transport for NSW Open Data (Opal Trips / Patronage). Not official data.
"""
import numpy as np
import pandas as pd
from pathlib import Path
from datetime import datetime, timedelta

RNG = np.random.default_rng(2026)
RAW = Path(__file__).resolve().parent.parent / "data" / "raw"
RAW.mkdir(parents=True, exist_ok=True)

# ---- Station / stop reference (anchored to real Sydney network) ----
STATIONS = [
    # station_id, name, mode, line, lat, lon, region
    ("ST001", "Central",            "Train",       "T1 / Multiple", -33.8830, 151.2060, "Sydney City"),
    ("ST002", "Town Hall",          "Train",       "T1 / Multiple", -33.8731, 151.2069, "Sydney City"),
    ("ST003", "Wynyard",            "Train",       "T1 / Multiple", -33.8657, 151.2058, "Sydney City"),
    ("ST004", "Parramatta",         "Train",       "T1 Western",    -33.8170, 151.0050, "Greater West"),
    ("ST005", "Strathfield",        "Train",       "T1 / T9",       -33.8716, 151.0938, "Inner West"),
    ("ST006", "Chatswood",          "Train",       "T1 North Shore",-33.7969, 151.1803, "North Shore"),
    ("ST007", "Hornsby",            "Train",       "T1 / T9",       -33.7028, 151.0990, "North Shore"),
    ("ST008", "Blacktown",          "Train",       "T1 Western",    -33.7688, 150.9063, "Greater West"),
    ("ST009", "Penrith",            "Train",       "T1 Western",    -33.7510, 150.6940, "Greater West"),
    ("ST010", "Liverpool",          "Train",       "T2 / T3",       -33.9200, 150.9230, "South West"),
    ("ST011", "Bondi Junction",     "Train",       "T4 Eastern",    -33.8917, 151.2486, "Eastern Suburbs"),
    ("ST012", "Hurstville",         "Train",       "T4 Illawarra",  -33.9676, 151.1020, "Southern"),
    ("ST013", "Sydenham",           "Train",       "T3 / T4",       -33.9156, 151.1670, "Inner West"),
    ("ST014", "Epping",             "Train",       "T9 / Metro",    -33.7727, 151.0817, "North Shore"),
    ("ST015", "Gosford",            "Train",       "Central Coast", -33.4270, 151.3420, "Central Coast"),
    ("M001",  "Tallawong",          "Metro",       "Metro NW",      -33.6920, 150.9060, "Greater West"),
    ("M002",  "Macquarie Park",     "Metro",       "Metro NW",      -33.7780, 151.1280, "North Shore"),
    ("M003",  "North Sydney (Metro)","Metro",      "Metro City",    -33.8400, 151.2070, "North Shore"),
    ("M004",  "Martin Place (Metro)","Metro",      "Metro City",    -33.8680, 151.2110, "Sydney City"),
    ("B001",  "QVB Stop",           "Bus",         "Bus",           -33.8718, 151.2069, "Sydney City"),
    ("B002",  "Railway Square",     "Bus",         "Bus",           -33.8836, 151.2030, "Sydney City"),
    ("B003",  "Bondi Beach",        "Bus",         "Bus",           -33.8908, 151.2743, "Eastern Suburbs"),
    ("B004",  "Manly Wharf (Bus)",  "Bus",         "Bus",           -33.7990, 151.2850, "Northern Beaches"),
    ("B005",  "Macquarie Centre",   "Bus",         "Bus",           -33.7770, 151.1270, "North Shore"),
    ("F001",  "Circular Quay",      "Ferry",       "Ferry",         -33.8610, 151.2110, "Sydney City"),
    ("F002",  "Manly Wharf",        "Ferry",       "F1 Manly",      -33.8000, 151.2840, "Northern Beaches"),
    ("F003",  "Parramatta Wharf",   "Ferry",       "F3 Parramatta", -33.8200, 151.0100, "Greater West"),
    ("L001",  "Central (LR)",       "Light Rail",  "L2 / L3",       -33.8835, 151.2050, "Sydney City"),
    ("L002",  "Randwick (LR)",      "Light Rail",  "L2",            -33.9140, 151.2410, "Eastern Suburbs"),
    ("L003",  "Dulwich Hill (LR)",  "Light Rail",  "L1",            -33.9040, 151.1390, "Inner West"),
]
stations = pd.DataFrame(STATIONS, columns=[
    "station_id", "station_name", "mode", "line", "lat", "lon", "region"])
stations.to_csv(RAW / "stations.csv", index=False)

# popularity weights (busier CBD/interchange stations)
weights = np.array([
    9, 8, 6, 7, 4, 5, 3, 4, 3, 3, 4, 3, 3, 3, 2,   # train
    2, 3, 4, 4,                                     # metro
    3, 3, 3, 2, 2,                                  # bus
    5, 4, 2,                                        # ferry
    3, 2, 2                                         # light rail
], dtype=float)
weights = weights / weights.sum()
st_ids = stations["station_id"].to_numpy()
st_mode = dict(zip(stations.station_id, stations["mode"]))

N_JOURNEYS = 130_000           # -> ~260k tap events
N_CARDS = 16_000
START = datetime(2026, 3, 2)   # a March 2026 month
DAYS = 28

fare_by_mode = {"Train": [3.20, 4.50, 5.80, 7.20], "Metro": [3.20, 4.50, 5.80],
                "Bus": [2.40, 3.20, 4.00], "Ferry": [6.43, 8.04], "Light Rail": [2.40, 3.20]}

cards = np.array([f"OPAL{700000+i}" for i in range(N_CARDS)])

rows = []
tap_id = 1
for j in range(N_JOURNEYS):
    card = cards[RNG.integers(0, N_CARDS)]
    day = START + timedelta(days=int(RNG.integers(0, DAYS)))
    # peak-skewed hour
    hour = int(RNG.choice(
        [7, 8, 9, 12, 13, 16, 17, 18, 19, 10, 11, 14, 15, 20, 21],
        p=[.12, .16, .07, .05, .05, .10, .14, .09, .05, .03, .03, .03, .03, .03, .02]))
    minute = int(RNG.integers(0, 60))
    on_time = day + timedelta(hours=hour, minutes=minute)
    # origin/destination
    o, d = RNG.choice(len(st_ids), size=2, replace=False, p=weights)
    on_station, off_station = st_ids[o], st_ids[d]
    mode = st_mode[on_station]
    dur = int(np.clip(RNG.normal(28, 14), 3, 120))
    off_time = on_time + timedelta(minutes=dur)
    fare = float(RNG.choice(fare_by_mode.get(mode, [3.20])))

    rows.append([tap_id, card, "TAP_ON", mode, on_station,
                 on_time.strftime("%Y-%m-%d %H:%M:%S"), ""]); tap_id += 1
    # ~3% of journeys have a missing/again-tap issue -> incomplete (noise for Silver)
    r = RNG.random()
    if r < 0.97:
        rows.append([tap_id, card, "TAP_OFF", mode, off_station,
                     off_time.strftime("%Y-%m-%d %H:%M:%S"),
                     "" if RNG.random() < 0.04 else f"{fare:.2f}"]); tap_id += 1
    # ~1.5% duplicate tap-on (double tap) -> dedupe work for Silver
    if RNG.random() < 0.015:
        rows.append([tap_id, card, "TAP_ON", mode, on_station,
                     on_time.strftime("%Y-%m-%d %H:%M:%S"), ""]); tap_id += 1

taps = pd.DataFrame(rows, columns=[
    "tap_id", "card_id", "event_type", "mode", "station_id", "event_time", "fare_amount"])
# shuffle to look like a raw unordered event feed
taps = taps.sample(frac=1.0, random_state=7).reset_index(drop=True)
taps.to_csv(RAW / "opal_taps.csv", index=False)

print("Wrote raw data to", RAW)
print(f"  opal_taps.csv : {len(taps):,} tap events  ({N_CARDS:,} cards, {DAYS} days)")
print(f"  stations.csv  : {len(stations)} stations/stops across "
      f"{stations['mode'].nunique()} modes")
print("\nEvent type mix:")
print(taps["event_type"].value_counts().to_string())
