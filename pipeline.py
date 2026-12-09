"""Q20 — one-command churn pipeline for the StreamBharat OTT gold layer.

Run in a Databricks notebook/session:
    %run does not apply — instead:  exec(open('/Workspace/Users/pgcpbdasourabhpatil068aug26@gmail.com/StreamBharat_OTT_Project/pipeline.py').read())
or dbutils-free equivalent from any notebook:
    import pipeline (after sys.path.insert) -> pipeline.main(spark)

Flow (all leakage-free: features come only from the cohort window, labels
from the 14 days after it):
  1. Build the TRAIN cohort ending 2026-08-31 (label = inactive Sep 1-14)
  2. Build the TEST  cohort ending 2026-09-30 (label = inactive Oct 1-14)
  3. Train a GBT classifier on the train cohort, evaluate AUC on the test cohort
  4. Score the latest cohort, rank all users by churn probability, persist
     workspace.streambharat.churn_top_risk (top-50k list; dataset holds 2,441 users)
"""
from pyspark.sql import functions as F, Window as W
from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.ml.classification import GBTClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator

CATALOG = "workspace.streambharat"
TRAIN_END, TEST_END = "2026-08-31", "2026-09-30"
LABEL_DAYS = 14


def build_cohort(pc, sp, cohort_end_s, label_days=LABEL_DAYS):
    """Features from the ~92 days before cohort_end; churn label from the
    14 days after it. No post-window data touches the features."""
    ce = F.lit(cohort_end_s).cast("date")
    cs = F.date_sub(ce, 92)
    acts = (pc.filter((F.col("event_date") <= ce) & (F.col("event_date") > cs))
        .groupBy("user_id", "event_date").agg(F.count("*").alias("ev")))
    feat = (acts.groupBy("user_id").agg(
        F.countDistinct("event_date").alias("active_days"),
        F.sum("ev").alias("events"),
        F.datediff(F.max("event_date"), F.min("event_date")).alias("span_days"),
        F.datediff(ce, F.max("event_date")).alias("recency_days")))
    post = (pc.filter((F.col("event_date") > ce)
            & (F.col("event_date") <= F.date_add(ce, label_days)))
        .select("user_id").distinct().withColumn("churned", F.lit(0)))
    plan = (sp.filter(F.col("start_date") <= ce)
        .withColumn("rn", F.row_number().over(
            W.partitionBy("user_id").orderBy(F.desc("start_date"))))
        .filter("rn = 1").select("user_id", "plan"))
    return (feat.join(post, "user_id", "left").fillna({"churned": 1})
        .join(plan, "user_id", "left").fillna({"plan": "unknown"}))


def main(spark):
    pc = spark.table(f"{CATALOG}.playback_clean")
    sp = spark.table(f"{CATALOG}.subscription_periods")

    train = build_cohort(pc, sp, TRAIN_END).cache()
    test = build_cohort(pc, sp, TEST_END).cache()
    print(f"train: {train.count()} users, churn "
          f"{train.filter('churned=1').count() / train.count():.4f}")
    print(f"test : {test.count()} users, churn "
          f"{test.filter('churned=1').count() / test.count():.4f}")

    model = Pipeline(stages=[
        StringIndexer(inputCol="plan", outputCol="plan_idx", handleInvalid="skip"),
        VectorAssembler(inputCols=["active_days", "events", "span_days",
                                   "recency_days", "plan_idx"],
                        outputCol="features"),
        GBTClassifier(labelCol="churned", featuresCol="features",
                      maxIter=30, maxDepth=5, seed=42),
    ]).fit(train)

    pred = model.transform(test)
    ev_roc = BinaryClassificationEvaluator(labelCol="churned",
        rawPredictionCol="rawPrediction", metricName="areaUnderROC")
    ev_pr = BinaryClassificationEvaluator(labelCol="churned",
        rawPredictionCol="rawPrediction", metricName="areaUnderPR")
    print(f"test AUC-ROC: {ev_roc.evaluate(pred):.4f} | "
          f"AUC-PR: {ev_pr.evaluate(pred):.4f}")

    # driver-side probability extraction (VectorUDT is not subscriptable
    # on Spark Connect), then rank and persist the risk list
    pdf = (pred.select("user_id", "plan", "active_days", "recency_days",
                       "churned", "probability").toPandas())
    pdf["churn_prob"] = pdf["probability"].map(lambda v: round(float(v[1]), 4))
    pdf = (pdf.drop(columns=["probability"])
        .sort_values("churn_prob", ascending=False).reset_index(drop=True))
    pdf["risk_rank"] = pdf.index + 1

    (spark.createDataFrame(pdf)
        .select("risk_rank", "user_id", "plan", "active_days",
                "recency_days", "churn_prob", "churned")
        .write.mode("overwrite").saveAsTable(f"{CATALOG}.churn_top_risk"))
    n = spark.table(f"{CATALOG}.churn_top_risk").count()
    print(f"persisted {CATALOG}.churn_top_risk: {n} rows "
          f"(top-50k list; dataset holds {n} users)")
    return model


if __name__ == "__main__":
    # direct script execution (e.g. %python exec(open(...).read()))
    try:
        spark  # noqa: F821
    except NameError:
        from pyspark.sql import SparkSession
        spark = SparkSession.builder.getOrCreate()
    main(spark)
