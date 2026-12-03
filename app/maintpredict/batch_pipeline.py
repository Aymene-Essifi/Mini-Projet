"""Pipeline médaillon, contrôles qualité, Gold et apprentissage MLlib."""

from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from pathlib import Path

import mlflow
import mlflow.spark
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import functions as F

from maintpredict.quality import validate_with_great_expectations
from maintpredict.spark_common import create_spark, lakehouse_path


FEATURE_COLUMNS = [
    "temperature_c",
    "vibration_mm_s",
    "pressure_bar",
    "load_pct",
    "operating_hours",
]


def write_json(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(payload, indent=2, default=str), encoding="utf-8")
    os.replace(temporary, path)


def main() -> None:
    root = Path(os.environ.get("DATA_ROOT", "/data"))
    bronze_path = lakehouse_path("bronze", "sensor_events")
    if not Path(bronze_path).exists():
        raise FileNotFoundError(
            "Delta Bronze est absent (%s); vérifier Debezium et Spark streaming."
            % bronze_path
        )

    spark = create_spark("MaintiPredict-quality-gold-ml")
    bronze = spark.read.format("delta").load(bronze_path)
    current = (
        bronze.filter(F.col("operation").isin("c", "r", "u"))
        .filter(F.col("event_id").isNotNull())
        .dropDuplicates(["event_id"])
    )
    silver = (
        current.withColumn("event_time", F.to_timestamp("event_time"))
        .withColumn("temperature_c", F.col("temperature_c").cast("double"))
        .withColumn("vibration_mm_s", F.col("vibration_mm_s").cast("double"))
        .withColumn("pressure_bar", F.col("pressure_bar").cast("double"))
        .withColumn("load_pct", F.col("load_pct").cast("double"))
        .withColumn("operating_hours", F.col("operating_hours").cast("double"))
        .withColumn("failure_next_24h", F.col("failure_next_24h").cast("boolean"))
    )
    invalid = (
        F.col("machine_id").isNull()
        | F.col("event_time").isNull()
        | F.col("temperature_c").isNull()
        | (F.col("temperature_c") < -20.0)
        | (F.col("temperature_c") > 180.0)
        | F.col("vibration_mm_s").isNull()
        | (F.col("vibration_mm_s") < 0.0)
        | (F.col("vibration_mm_s") > 60.0)
        | F.col("pressure_bar").isNull()
        | F.col("load_pct").isNull()
        | F.col("operating_hours").isNull()
        | F.col("failure_next_24h").isNull()
    )
    valid_silver = silver.filter(~invalid)
    total_count = silver.count()
    valid_count = valid_silver.count()
    if total_count == 0:
        raise RuntimeError("Aucun événement exploitable n'a été reçu en Bronze.")
    if valid_count == 0:
        raise RuntimeError("Aucune ligne conforme ne peut être publiée en Silver.")

    ge_result = validate_with_great_expectations(
        valid_silver.select(
            "machine_id", "event_time", "temperature_c", "vibration_mm_s"
        ).toPandas()
    )
    if not ge_result["success"]:
        raise RuntimeError(
            "Great Expectations a échoué; Silver/Gold ne seront pas publiées."
        )
    if valid_count < 20:
        raise RuntimeError(
            "Au moins 20 événements valides sont nécessaires pour entraîner le modèle."
        )

    silver_path = lakehouse_path("silver", "sensor_events")
    valid_silver.write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).save(silver_path)

    valid_silver.createOrReplaceTempView("silver_sensor_events")
    gold = spark.sql(
        """
        SELECT
            to_date(event_time) AS event_date,
            machine_id,
            count(*) AS event_count,
            avg(temperature_c) AS avg_temperature_c,
            avg(vibration_mm_s) AS avg_vibration_mm_s,
            avg(pressure_bar) AS avg_pressure_bar,
            avg(load_pct) AS avg_load_pct,
            sum(CASE WHEN failure_next_24h THEN 1 ELSE 0 END) AS failures_next_24h
        FROM silver_sensor_events
        GROUP BY to_date(event_time), machine_id
        """
    ).withColumn(
        "failure_rate", F.col("failures_next_24h") / F.col("event_count")
    )
    gold.write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).save(lakehouse_path("gold", "machine_daily_kpis"))

    assembler = VectorAssembler(
        inputCols=FEATURE_COLUMNS, outputCol="raw_features", handleInvalid="error"
    )
    scaler = StandardScaler(
        inputCol="raw_features", outputCol="features", withMean=True, withStd=True
    )
    classifier = LogisticRegression(
        featuresCol="features",
        labelCol="label",
        maxIter=50,
        regParam=0.05,
        elasticNetParam=0.0,
    )
    pipeline = Pipeline(stages=[assembler, scaler, classifier])
    model_data = valid_silver.withColumn(
        "label", F.col("failure_next_24h").cast("double")
    )
    train_df, test_df = model_data.randomSplit([0.8, 0.2], seed=42)
    train_count, test_count = train_df.count(), test_df.count()
    if train_count < 10 or test_count < 2:
        raise RuntimeError("Découpage apprentissage/test trop petit.")
    if train_df.select("label").distinct().count() < 2 or test_df.select(
        "label"
    ).distinct().count() < 2:
        raise RuntimeError(
            "Les partitions apprentissage et test doivent contenir les deux classes."
        )
    model = pipeline.fit(train_df)
    predictions = model.transform(test_df)
    evaluator = BinaryClassificationEvaluator(
        labelCol="label",
        rawPredictionCol="rawPrediction",
        metricName="areaUnderROC",
    )
    auc = float(evaluator.evaluate(predictions))
    confusion = predictions.groupBy("label", "prediction").count().collect()
    matrix = {
        "true_%s_pred_%s" % (
            int(row["label"]),
            int(row["prediction"]),
        ): int(row["count"])
        for row in confusion
    }
    true_positive = predictions.filter(
        (F.col("prediction") == 1.0) & (F.col("label") == 1.0)
    ).count()
    predicted_positive = predictions.filter(F.col("prediction") == 1.0).count()
    actual_positive = predictions.filter(F.col("label") == 1.0).count()
    precision = true_positive / predicted_positive if predicted_positive else 0.0
    recall = true_positive / actual_positive if actual_positive else 0.0
    f1 = (
        2 * precision * recall / (precision + recall)
        if precision + recall
        else 0.0
    )
    prediction_count = predictions.count()
    accuracy = predictions.filter(
        F.col("prediction") == F.col("label")
    ).count() / prediction_count

    mlflow.set_tracking_uri(os.environ.get("MLFLOW_TRACKING_URI", "http://mlflow:5000"))
    mlflow.set_experiment("MaintiPredict - risque de défaillance")
    with mlflow.start_run(
        run_name="maintenance-"
        + datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
    ):
        mlflow.log_params(
            {
                "algorithm": "Spark MLlib LogisticRegression",
                "features": ",".join(FEATURE_COLUMNS),
                "train_rows": train_count,
                "test_rows": test_count,
                "random_seed": 42,
                "threshold": classifier.getThreshold(),
            }
        )
        mlflow.log_metrics(
            {
                "roc_auc": auc,
                "accuracy": float(accuracy),
                "precision": float(precision),
                "recall": float(recall),
                "f1": float(f1),
                "rows_total": float(total_count),
                "rows_valid": float(valid_count),
                "quality_pass_rate": valid_count / total_count,
            }
        )
        mlflow.log_dict(ge_result, "quality/great_expectations.json")
        mlflow.log_dict(matrix, "evaluation/confusion_matrix.json")
        mlflow.spark.log_model(model, "model")
        run_id = mlflow.active_run().info.run_id

    summary = valid_silver.agg(
        F.count("*").alias("event_count"),
        F.avg("temperature_c").alias("avg_temperature_c"),
        F.avg("vibration_mm_s").alias("avg_vibration_mm_s"),
        F.avg("pressure_bar").alias("avg_pressure_bar"),
        F.avg(F.col("failure_next_24h").cast("double")).alias("failure_rate"),
        F.approx_count_distinct("machine_id").alias("machine_count"),
    ).first()
    report = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "event_count": int(summary["event_count"]),
        "machine_count": int(summary["machine_count"]),
        "avg_temperature_c": float(summary["avg_temperature_c"]),
        "avg_vibration_mm_s": float(summary["avg_vibration_mm_s"]),
        "avg_pressure_bar": float(summary["avg_pressure_bar"]),
        "failure_rate": float(summary["failure_rate"]),
        "quality": {
            "rows_received": total_count,
            "rows_valid": valid_count,
            "rows_rejected": total_count - valid_count,
            "expectations_passed": ge_result["successful_expectations"],
            "expectations_evaluated": ge_result["evaluated_expectations"],
        },
        "model": {
            "run_id": run_id,
            "roc_auc": auc,
            "accuracy": float(accuracy),
            "precision": float(precision),
            "recall": float(recall),
            "f1": float(f1),
            "confusion_matrix": matrix,
        },
    }
    write_json(root / "reports" / "latest_run.json", report)
    write_json(root / "monitoring" / "gold_metrics.json", report)
    print(json.dumps(report, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()