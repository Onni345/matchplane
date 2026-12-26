"""Offline rating calibration and expansion-curve counterfactual replay (PySpark).

Reads match outcome Parquet archives (or generates a synthetic dataset with
--generate-sample), fits a party-size MMR offset from win-rate residuals,
evaluates candidate search-expansion curves on wait-time vs. balance quality,
and writes a candidate_config.json report for controlled submission to Raft.
"""

import argparse
import json
import math
import random
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def generate_sample_parquet(spark: SparkSession, path: str, rows: int = 5000) -> None:
    rng = random.Random(42)
    records = []
    for i in range(rows):
        party_size = rng.choices([1, 2, 3, 5], weights=[60, 20, 12, 8])[0]
        base_mmr = int(rng.gauss(1500, 260))
        opp_mmr = base_mmr + int(rng.gauss(0, 180))
        # Simulate slight coordination edge for larger stacks.
        true_advantage = (base_mmr - opp_mmr) + (party_size - 1) * 18
        win_prob = 1.0 / (1.0 + math.exp(-true_advantage / 140.0))
        won = 1 if rng.random() < win_prob else 0
        mmr_spread = abs(base_mmr - opp_mmr)
        wait_ms = max(250, int(rng.expovariate(1 / 4500.0) + (0 if mmr_spread < 120 else 3500)))
        records.append((f"m-{i}", "ranked-5v5", "na-gold-0", party_size, base_mmr, opp_mmr, mmr_spread, wait_ms, won))

    cols = [
        "match_id",
        "pool_id",
        "pool_shard_id",
        "party_size",
        "team_mmr",
        "opp_mmr",
        "mmr_spread",
        "wait_ms",
        "won",
    ]
    df = spark.createDataFrame(records, cols)
    df.write.mode("overwrite").parquet(path)


def calibrate(spark: SparkSession, input_path: str, output_path: str) -> dict:
    df = spark.read.parquet(input_path)

    # 1. Party-size win-rate residual calibration.
    expected = F.lit(1.0) / (F.lit(1.0) + F.exp(-(F.col("team_mmr") - F.col("opp_mmr")) / F.lit(140.0)))
    residuals = (
        df.withColumn("expected_win", expected)
        .withColumn("residual", F.col("won") - F.col("expected_win"))
        .groupBy("party_size")
        .agg(
            F.count("*").alias("samples"),
            F.round(F.avg("residual"), 4).alias("avg_win_residual"),
            F.round(F.avg("mmr_spread"), 1).alias("avg_mmr_spread"),
            F.round(F.expr("percentile_approx(wait_ms, 0.95)"), 1).alias("wait_p95_ms"),
        )
        .orderBy("party_size")
    )
    party_offsets = {}
    for row in residuals.collect():
        # Convert win-rate residual into approximate MMR offset (linearized near p=0.5).
        offset = int(round(row["avg_win_residual"] * 4.0 * 140.0))
        party_offsets[str(row["party_size"])] = {
            "samples": row["samples"],
            "avg_win_residual": row["avg_win_residual"],
            "suggested_mmr_offset": offset,
        }

    # 2. Counterfactual curve grid: balance quality vs wait p95.
    grid = [
        {"base_mmr_spread": 80, "spread_slope_per_sec": 15},
        {"base_mmr_spread": 120, "spread_slope_per_sec": 25},
        {"base_mmr_spread": 160, "spread_slope_per_sec": 40},
    ]
    curve_results = []
    for c in grid:
        max_allowed = F.lit(c["base_mmr_spread"]) + (F.col("wait_ms") / F.lit(1000.0)) * F.lit(c["spread_slope_per_sec"])
        sim = df.withColumn("eligible", F.col("mmr_spread") <= max_allowed)
        agg = sim.agg(
            F.round(F.avg(F.col("eligible").cast("double")), 4).alias("match_rate"),
            F.round(F.avg(F.when(F.col("eligible"), F.col("mmr_spread"))), 1).alias("avg_spread"),
            F.round(F.expr("percentile_approx(CASE WHEN eligible THEN wait_ms END, 0.95)"), 1).alias("wait_p95_ms"),
        ).collect()[0]
        curve_results.append({
            **c,
            "match_rate": agg["match_rate"],
            "avg_spread": agg["avg_spread"],
            "wait_p95_ms": agg["wait_p95_ms"],
        })

    # Choose tightest curve achieving >= 90% match rate, else widest curve.
    chosen = next((r for r in curve_results if (r["match_rate"] or 0) >= 0.90), curve_results[-1])
    report = {
        "pool_id": "ranked-5v5",
        "recommended_config": {
            "pool_id": "ranked-5v5",
            "team_size": 5,
            "base_mmr_spread": chosen["base_mmr_spread"],
            "spread_slope_per_sec": chosen["spread_slope_per_sec"],
            "max_wait_ms": 60000,
            "compatible": True,
        },
        "party_mmr_offsets": party_offsets,
        "curve_evaluation": curve_results,
    }

    Path(output_path).parent.mkdir(parents=True, exist_ok=True)
    Path(output_path).write_text(json.dumps(report, indent=2) + "\n")
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description="Matchplane offline rating calibration and curve replay")
    parser.add_argument("--input", default="data/outcomes.parquet", help="Input Parquet path")
    parser.add_argument("--output", default="data/candidate_config.json", help="Output report JSON path")
    parser.add_argument("--generate-sample", action="store_true", help="Generate synthetic Parquet input first")
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("matchplane-calibrate")
        .master("local[2]")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    try:
        if args.generate_sample:
            generate_sample_parquet(spark, args.input)
        report = calibrate(spark, args.input, args.output)
        print(json.dumps(report, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
