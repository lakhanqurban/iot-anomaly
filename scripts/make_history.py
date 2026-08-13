"""Generate historical sensor readings for ML training / stats baselines.

Output is a JSONL file with one record per line. Used by:
  * scripts/make_history.py  -> data/history.jsonl
  * pipeline --sensor_stats  -> per-sensor mean/std baselines
  * pipeline --ml_history     -> Isolation Forest training data
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import random
import sys


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate historical sensor history JSONL.")
    parser.add_argument("--output", default="data/history.jsonl")
    parser.add_argument("--sensors", type=int, default=20)
    parser.add_argument("--per_sensor", type=int, default=500)
    parser.add_argument("--mean", type=float, default=25.0)
    parser.add_argument("--std", type=float, default=5.0)
    parser.add_argument("--outliers", type=float, default=0.01)
    parser.add_argument("--seed", type=int, default=7)
    args = parser.parse_args()

    random.seed(args.seed)
    base = dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)
    os.makedirs(os.path.dirname(args.output) or ".", exist_ok=True)

    with open(args.output, "w", encoding="utf-8") as fh:
        for sensor_i in range(1, args.sensors + 1):
            sensor_id = f"sensor-{sensor_i:03d}"
            for i in range(args.per_sensor):
                if random.random() < args.outliers:
                    temp = args.mean + random.choice((-1, 1)) * (4.5 + random.random()) * args.std
                else:
                    temp = args.mean + random.gauss(0, args.std)
                ts = base + dt.timedelta(seconds=i, minutes=sensor_i)
                fh.write(json.dumps({
                    "sensor_id": sensor_id,
                    "device_id": f"device-{sensor_id}",
                    "metric": "temp",
                    "unit": "celsius",
                    "timestamp": ts.isoformat(),
                    "temp": round(temp, 3),
                }) + "\n")

    print(f"Wrote {args.sensors * args.per_sensor} history records to {args.output}")
    return 0


if __name__ == "__main__":
    sys.exit(main())