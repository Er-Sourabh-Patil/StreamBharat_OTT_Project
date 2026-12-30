"""Q19 — data-quality pytest suite for the StreamBharat gold layer.

Run inside a Databricks notebook/session (uses the ambient `spark`):
    import test_quality, sys; test_quality.run_all()
or via pytest with a session-scoped spark fixture in CI.
"""
from pyspark.sql import functions as F

CATALOG = "workspace.streambharat"

# ---- Q19 verified invariants (frozen 2026-11-30) ----
EXPECTED = {
    "playback_rows": 1_710_970,        # playback_clean total events
    "ad_cap_violations": 510,         # Q13 audit
    "kids_viol_campaigns": 12,        # campaigns serving ads on kids content
    "trending_rows": 33,              # trending_now_latest
    "als_recs_rows": 45_830,          # als_top10_recs (4,583 users x 10)
}


def _t(name):
    def deco(fn):
        fn._test = (name, fn)
        return fn
    return deco


@_t("playback_clean has no duplicate event ids")
def test_no_duplicate_events(spark):
    r = (spark.table(f"{CATALOG}.playback_clean")
         .groupBy("event_id").agg(F.count("*").alias("n"))
         .filter("n > 1").count())
    assert r == 0, f"{r} duplicate event_ids"


@_t("watch_time_daily has no negative minutes")
def test_no_negative_minutes(spark):
    r = spark.table(f"{CATALOG}.watch_time_daily").filter("minutes < 0").count()
    assert r == 0, f"{r} rows with negative minutes"


@_t("paid periods never truly overlap (resume rows end next day-1)")
def test_no_overlapping_paid_periods(spark):
    sp = spark.table(f"{CATALOG}.subscription_periods").filter("status='paid'")
    a = sp.select(F.col("user_id").alias("u1"), F.col("start_date").alias("s1"),
                  F.col("end_date").alias("e1"))
    b = sp.select(F.col("user_id").alias("u2"), F.col("start_date").alias("s2"),
                  F.col("end_date").alias("e2"))
    r = (a.join(b, (F.col("u1") == F.col("u2")) & (F.col("s1") < F.col("s2")))
         .filter(F.coalesce(F.col("e1"), F.lit("9999-12-31").cast("date")) >= F.col("s2"))
         .count())
    assert r == 0, f"{r} genuinely overlapping paid periods"


@_t("ad cap violations count matches the Q13 audit (510)")
def test_cap_violations(spark):
    r = spark.table(f"{CATALOG}.ad_cap_violations").count()
    assert r == EXPECTED["ad_cap_violations"], f"{r} != {EXPECTED['ad_cap_violations']}"


@_t("kids safety: 12 campaigns served ads on kids content (flagged, not zero)")
def test_kids_safety_flagged(spark):
    r = spark.table(f"{CATALOG}.kids_safety_violations").count()
    assert r == EXPECTED["kids_viol_campaigns"], f"{r} != {EXPECTED['kids_viol_campaigns']}"


@_t("top10_by_state has at most 10 rows per state")
def test_top10_per_state(spark):
    r = (spark.table(f"{CATALOG}.top10_by_state").groupBy("state").agg(F.count("*").alias("n"))
         .filter("n > 10").count())
    assert r == 0, "some state has more than 10 rows"


@_t("ALS rec table holds exactly 10 recs per user")
def test_als_ten_per_user(spark):
    r = (spark.table(f"{CATALOG}.als_top10_recs").groupBy("profile_id").agg(F.count("*").alias("n"))
         .filter("n != 10").count())
    assert r == 0, "some profile does not have exactly 10 recommendations"


@_t("published-metrics freeze: computed MAU within +1% of published")
def test_metrics_freeze(spark):
    pc = spark.table(f"{CATALOG}.playback_clean")
    pub = (spark.read.csv("/Volumes/workspace/default/streambharat_files/extracted/"
                          "StreamBharat_dataset/data/raw/reference/published_metrics.csv",
                          header=True, inferSchema=True))
    mau = (pc.groupBy(F.date_trunc("month", "event_date").alias("month"), "user_id")
           .agg(F.lit(1).alias("x")).groupBy("month").agg(F.count("*").alias("mau")))
    pm = pub.filter("metric='monthly_active_users'").select(
        F.col("month").alias("pm"), F.col("value").alias("pub"))
    diff = (mau.join(pm, F.col("month") == F.col("pm"))
           .withColumn("pct", (F.col("mau") - F.col("pub")) / F.col("pub") * 100)
           .select(F.max("pct").alias("mx"), F.min("pct").alias("mn")).first())
    assert diff["mn"] >= 0 and diff["mx"] <= 1.0, \
        f"MAU drift out of [0%, +1%]: {diff['mn']}..{diff['mx']}"


TESTS = [fn for fn in list(globals().values())
         if callable(fn) and hasattr(fn, "_test")]


def run_all(spark=None, stop_at_fail=False):
    spark = spark or globals().get("spark")
    assert spark, "no SparkSession available"
    failures = 0
    for fn in TESTS:
        name = fn._test[0]
        try:
            fn(spark)
            print(f"  [PASS] {name}")
        except AssertionError as e:
            failures += 1
            print(f"  [FAIL] {name}: {e}")
            if stop_at_fail:
                break
    print(f"\n{len(TESTS) - failures}/{len(TESTS)} tests passed")
    return failures
