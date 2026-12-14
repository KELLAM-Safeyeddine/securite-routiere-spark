"""Collecte NARSA, harmonisation des tableaux et traitements Spark.

À lancer depuis la racine : python -B -m src.pipeline <commande>.
Les fichiers de fonctionnement sont placés hors du dépôt.
"""

import argparse
from decimal import Decimal
from http.client import HTTPException
import json
import os
from pathlib import Path
import sys
import tempfile
import time
import unicodedata
from urllib.parse import urlencode
from urllib.error import URLError
from urllib.request import Request, urlopen

from openpyxl import load_workbook
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import MulticlassClassificationEvaluator, RegressionEvaluator
from pyspark.ml.feature import SQLTransformer, VectorAssembler
from pyspark.ml.regression import LinearRegression
from pyspark.sql import SparkSession
from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType

ROOT = Path(__file__).resolve().parents[1]
SOURCES = {
    2021: "statistiques-des-accidents-de-la-circulation-routiere-2021",
    2022: "statistiques-des-accidents-de-la-circulation-routiere-de-l-annee-2022",
    2023: "statistiques-des-accidents-de-la-circulation-routiere-2023",
    2024: "statistiques-des-accidents-de-la-circulation-routiere-2024",
}
PORTAL = "https://data.gov.ma/data"
RUNTIME = Path(tempfile.gettempdir()) / "processus_bigdata"
SCHEMA = StructType([
    StructField("annee", IntegerType(), False),
    StructField("milieu_source", StringType(), False),
    StructField("indicateur_source", StringType(), False),
    StructField("nombre", LongType(), False),
])
INDICATORS = {
    "total accidents": "accidents", "tues": "tues",
    "blesses graves": "blesses_graves", "blesses legers": "blesses_legers",
    "total victimes": "victimes",
}
CLASSES = {0: "Agglomération", 1: "Hors agglomération"}
RATIOS = ["tues_pour_100_accidents", "graves_pour_100_accidents", "victimes_par_accident"]
MODEL_NAMES = ("regression_test", "classification", "regression_projection")


def normalize(value):
    text = unicodedata.normalize("NFKD", str(value))
    return " ".join("".join(c for c in text if not unicodedata.combining(c)).lower().split())


def fetch(url):
    """Retente une connexion interrompue, sans masquer un échec définitif."""
    for attempt in range(3):
        try:
            request = Request(url, headers={"User-Agent": "EMSI-SecuriteRoutiere/1.0"})
            with urlopen(request, timeout=20) as response:
                return response.read()
        except (URLError, HTTPException, TimeoutError, ConnectionError):
            if attempt == 2:
                raise
            print(f"Connexion interrompue ; nouvelle tentative {attempt + 2}/3", flush=True)
            time.sleep(attempt + 1)


def download():
    """Résout les ressources avec CKAN et conserve les XLSX bruts."""
    (ROOT / "data").mkdir(exist_ok=True)
    for year, slug in SOURCES.items():
        api = f"{PORTAL}/api/3/action/package_show?{urlencode({'id': slug})}"
        metadata = json.loads(fetch(api))
        if not metadata.get("success"):
            raise ValueError(f"Échec CKAN pour {year}")
        resources = [r for r in metadata["result"]["resources"] if r["format"].upper() == "XLSX"]
        if len(resources) != 1:
            raise ValueError(f"{year} : une ressource XLSX unique est attendue")
        content = fetch(resources[0]["url"])
        target = ROOT / "data" / f"accidents_{year}.xlsx"
        stage = target.with_suffix(".part")
        stage.write_bytes(content)
        # Vérifie le format avant de remplacer la copie locale.
        with stage.open("rb") as handle:
            workbook = load_workbook(handle, read_only=True, data_only=True)
            workbook.close()
        stage.replace(target)
        print(f"{year} : {target.relative_to(ROOT)} ; {resources[0]['url']}", flush=True)


def inspect_workbooks():
    """Lit chacun des classeurs ; aucune ligne n'est un accident individuel."""
    output = []
    for year in SOURCES:
        path = ROOT / "data" / f"accidents_{year}.xlsx"
        with path.open("rb") as handle:
            workbook = load_workbook(handle, read_only=True, data_only=True)
            if workbook.sheetnames != ["Feuil1"]:
                raise ValueError(f"{year} : feuilles inattendues {workbook.sheetnames}")
            rows = [list(row) for row in workbook.active.values if any(v is not None for v in row)]
            workbook.close()
        headers, values = rows[0], rows[1:]
        if normalize(headers[0]) != f"annee {year}":
            raise ValueError(f"{year} : en-tête annuel inattendu")
        if [normalize(h) for h in headers[1:]] != ["agglomeration", "hors agglomeration", "total"]:
            raise ValueError(f"{year} : colonnes de milieu inattendues")
        if len(values) != 5 or {normalize(r[0]) for r in values} != set(INDICATORS):
            raise ValueError(f"{year} : indicateurs inattendus")
        for row in values:
            if any(not isinstance(v, (int, float)) or v < 0 or int(v) != v for v in row[1:]):
                raise ValueError(f"{year} : effectif manquant, négatif ou non entier : {row}")
            if row[1] + row[2] != row[3]:
                raise ValueError(f"{year} : total national incohérent : {row}")
        by_name = {normalize(r[0]): r[1:] for r in values}
        for column in range(3):
            victims = sum(by_name[name][column] for name in ("tues", "blesses graves", "blesses legers"))
            if victims != by_name["total victimes"][column]:
                raise ValueError(f"{year} : total des victimes incohérent")
        output.append({"annee": year, "feuille": "Feuil1", "colonnes": headers, "lignes": values})
    return output


def source_rows():
    """Déplie les tableaux ; le nettoyage sémantique reste dans Spark SQL."""
    for book in inspect_workbooks():
        for row in book["lignes"]:
            for column in (1, 2):
                yield {"annee": book["annee"], "milieu_source": book["colonnes"][column],
                       "indicateur_source": row[0], "nombre": int(row[column])}


def simulate(interval=3.0, on_arrival=None):
    """Dépose un lot par année de façon atomique dans le dossier surveillé."""
    inbox = RUNTIME / "inbox"
    inbox.mkdir(parents=True, exist_ok=True)
    rows = list(source_rows())
    for index, year in enumerate(SOURCES):
        target = inbox / f"{year}.json"
        if target.exists():
            print(f"{year} déjà déposé", flush=True)
            continue
        # Le fichier .part reste hors du dossier surveillé jusqu'au renommage.
        stage = RUNTIME / f"{year}.part"
        stage.write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows if r["annee"] == year), encoding="utf-8")
        stage.replace(target)
        print(f"Lot {year} : 10 lignes déposées", flush=True)
        if on_arrival:
            on_arrival()
        if index < len(SOURCES) - 1:
            time.sleep(interval)


def spark_session():
    # Le même interpréteur doit être utilisé par le pilote et les workers Python.
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    RUNTIME.mkdir(parents=True, exist_ok=True)
    session = (SparkSession.builder.master("local[2]").appName("EMSI-SecuriteRoutiere")
               .config("spark.driver.host", "127.0.0.1")
               .config("spark.sql.shuffle.partitions", "2")
               .config("spark.sql.warehouse.dir", (RUNTIME / "warehouse").as_uri())
               .config("spark.local.dir", str(RUNTIME / "spark-local"))
               .config("spark.ui.showConsoleProgress", "false")
               .config("spark.ui.enabled", "true").getOrCreate())
    session.sparkContext.setLogLevel("ERROR")
    print(f"Interface Spark : {session.sparkContext.uiWebUrl}", flush=True)
    return session


def clean_sql(spark, frame):
    """Normalise les libellés et valide les effectifs avec des requêtes SQL."""
    frame.createOrReplaceTempView("arrivees")
    cleaned = spark.sql("""
        SELECT CAST(annee AS INT) AS annee,
               CASE lower(trim(milieu_source))
                   WHEN 'agglomération' THEN 'agglomeration'
                   WHEN 'hors agglomération' THEN 'hors_agglomeration'
               END AS milieu,
               CASE lower(trim(indicateur_source))
                   WHEN 'total accidents' THEN 'accidents'
                   WHEN 'tués' THEN 'tues'
                   WHEN 'blessés graves' THEN 'blesses_graves'
                   WHEN 'blessés légers' THEN 'blesses_legers'
                   WHEN 'total victimes' THEN 'victimes'
               END AS indicateur,
               CAST(nombre AS BIGINT) AS nombre
        FROM arrivees
    """)
    cleaned.createOrReplaceTempView("normalisees")
    invalid = spark.sql("""
        SELECT * FROM normalisees WHERE annee NOT BETWEEN 2021 AND 2024
          OR annee IS NULL OR milieu IS NULL OR indicateur IS NULL
          OR nombre IS NULL OR nombre < 0
    """).count()
    if invalid:
        raise ValueError(f"{invalid} lignes invalides : ingestion interrompue")
    duplicates = spark.sql("""
        SELECT annee, milieu, indicateur FROM normalisees
        GROUP BY annee, milieu, indicateur HAVING COUNT(*) > 1
    """).count()
    if duplicates:
        raise ValueError("Doublons dans un lot")
    return cleaned


def start_stream(spark, available_now=False):
    inbox = RUNTIME / "inbox"
    inbox.mkdir(parents=True, exist_ok=True)
    (RUNTIME / "progress").mkdir(exist_ok=True)
    frame = spark.readStream.schema(SCHEMA).option("maxFilesPerTrigger", 1).json(str(inbox))

    def consume(batch, batch_id):
        if batch.isEmpty():
            return
        # foreachBatch possède sa session SQL : les vues doivent y être résolues.
        cleaned = clean_sql(batch.sparkSession, batch).cache()
        try:
            count = cleaned.count()
            years = [r.annee for r in cleaned.select("annee").distinct().collect()]
            # Réexécuter un batch remplace sa partition et évite un double comptage.
            cleaned.write.mode("overwrite").parquet(str(RUNTIME / "processed" / f"batch_{batch_id:04d}"))
            progress = {"batch": batch_id, "annees": sorted(years), "lignes": count}
            stage = RUNTIME / "progress" / f"batch_{batch_id:04d}.part"
            stage.write_text(json.dumps(progress), encoding="utf-8")
            stage.replace(stage.with_suffix(".json"))
            print(json.dumps(progress), flush=True)
        finally:
            cleaned.unpersist()

    writer = (frame.writeStream.foreachBatch(consume).outputMode("append")
              .option("checkpointLocation", str(RUNTIME / "checkpoint")))
    writer = writer.trigger(availableNow=True) if available_now else writer.trigger(processingTime="2 seconds")
    return writer.start()


def load_processed(spark):
    paths = sorted((RUNTIME / "processed").glob("batch_*"))
    if not paths:
        raise FileNotFoundError("Aucune donnée ingérée. Lancer le streaming et la simulation.")
    frame = spark.read.parquet(*map(str, paths))
    frame.createOrReplaceTempView("observations")
    duplicates = spark.sql("""
        SELECT annee, milieu, indicateur FROM observations
        GROUP BY annee, milieu, indicateur HAVING COUNT(*) > 1
    """).count()
    if duplicates:
        raise ValueError("Doublons entre lots : utiliser un nouveau dossier de fonctionnement")
    return frame


def analysis(spark, frame):
    frame.createOrReplaceTempView("observations")
    spark.sql("""
        CREATE OR REPLACE TEMP VIEW bilan AS
        SELECT annee, milieu,
            SUM(CASE WHEN indicateur = 'accidents' THEN nombre ELSE 0 END) AS accidents,
            SUM(CASE WHEN indicateur = 'tues' THEN nombre ELSE 0 END) AS tues,
            SUM(CASE WHEN indicateur = 'blesses_graves' THEN nombre ELSE 0 END) AS blesses_graves,
            SUM(CASE WHEN indicateur = 'blesses_legers' THEN nombre ELSE 0 END) AS blesses_legers,
            SUM(CASE WHEN indicateur = 'victimes' THEN nombre ELSE 0 END) AS victimes
        FROM observations GROUP BY annee, milieu
    """)
    by_environment = spark.sql("""
        SELECT *, ROUND(100.0 * tues / NULLIF(accidents, 0), 3) AS tues_pour_100_accidents,
            ROUND(100.0 * (tues + blesses_graves) / NULLIF(victimes, 0), 3) AS part_victimes_graves_pct
        FROM bilan ORDER BY annee, milieu
    """)
    annual = spark.sql("""
        WITH totaux AS (
            SELECT annee, SUM(accidents) AS accidents, SUM(tues) AS tues,
                SUM(blesses_graves) AS blesses_graves, SUM(blesses_legers) AS blesses_legers,
                SUM(victimes) AS victimes FROM bilan GROUP BY annee
        )
        SELECT *, ROUND(100.0 * (accidents / LAG(accidents) OVER (ORDER BY annee) - 1), 3)
            AS evolution_accidents_pct FROM totaux ORDER BY annee
    """)
    return {"par_milieu": by_environment, "par_annee": annual}


def records(frame):
    # Les ratios SQL peuvent être des Decimal ; la restitution JSON attend des nombres natifs.
    return [{key: float(value) if isinstance(value, Decimal) else value
             for key, value in row.asDict(recursive=True).items()} for row in frame.collect()]


def ml_table(spark, frame):
    """Huit contextes année–milieu ; chaque contexte a le même poids."""
    analysis(spark, frame)
    table = spark.sql("""
        SELECT *, CASE milieu WHEN 'agglomeration' THEN 0.0
                      WHEN 'hors_agglomeration' THEN 1.0 END AS label,
            100.0 * tues / NULLIF(accidents, 0) AS tues_pour_100_accidents,
            100.0 * blesses_graves / NULLIF(accidents, 0) AS graves_pour_100_accidents,
            1.0 * victimes / NULLIF(accidents, 0) AS victimes_par_accident
        FROM bilan
    """)
    table.createOrReplaceTempView("contextes_ml")
    invalid = spark.sql("""
        SELECT * FROM contextes_ml WHERE accidents <= 0 OR label IS NULL
          OR tues_pour_100_accidents IS NULL OR graves_pour_100_accidents IS NULL
          OR victimes_par_accident IS NULL
    """).count()
    complete = spark.sql("""
        SELECT annee, milieu FROM observations GROUP BY annee, milieu
        HAVING COUNT(*) = 5 AND COUNT(DISTINCT indicateur) = 5
    """).count()
    if invalid or frame.count() != 40 or table.count() != 8 or complete != 8:
        raise ValueError("Les modèles exigent les huit contextes complets 2021–2024, sans doublons")
    return table


def regression_pipeline():
    """Année centrée et milieu binaire : une pente commune aux deux milieux."""
    return Pipeline(stages=[
        SQLTransformer(statement="""
            SELECT *, CAST(annee - 2021 AS DOUBLE) AS annee_centree,
                CASE milieu WHEN 'agglomeration' THEN 0.0
                    WHEN 'hors_agglomeration' THEN 1.0 END AS milieu_code
            FROM __THIS__
        """),
        VectorAssembler(inputCols=["annee_centree", "milieu_code"], outputCol="features"),
        LinearRegression(labelCol="accidents", regParam=0.0, elasticNetParam=0.0,
                         solver="normal", maxIter=100),
    ])


def train_models(spark, frame):
    """Deux méthodes MLlib ; modèle de test distinct de la régression de projection."""
    table = ml_table(spark, frame)
    training = spark.sql("SELECT * FROM contextes_ml WHERE annee BETWEEN 2021 AND 2023")
    if training.count() != 6:
        raise ValueError("L'entraînement exige six contextes sur 2021–2023")
    classifier = Pipeline(stages=[
        VectorAssembler(inputCols=RATIOS, outputCol="features"),
        RandomForestClassifier(numTrees=50, maxDepth=2, maxBins=8, seed=42,
                               featureSubsetStrategy="sqrt"),
    ])
    models = {"regression_test": regression_pipeline().fit(training),
              "classification": classifier.fit(training)}
    # Cette régression finale inclut 2024 et n'est jamais utilisée pour mesurer le test 2024.
    models["regression_projection"] = regression_pipeline().fit(table)
    for name, model in models.items():
        model.write().overwrite().save(str(RUNTIME / "models_v2" / name))
    return models


def evaluate_models(spark, frame, models=None):
    """Métriques sur deux contextes de 2024 et scénario linéaire jusqu'en 2035."""
    ml_table(spark, frame)
    testing = spark.sql("SELECT * FROM contextes_ml WHERE annee = 2024")
    if models is None:
        models = {name: PipelineModel.load(str(RUNTIME / "models_v2" / name)) for name in MODEL_NAMES}
    regression = models["regression_test"].transform(testing)
    regression.createOrReplaceTempView("regression_test")
    regression = spark.sql("""
        SELECT r.annee, r.milieu, r.accidents, r.prediction,
            r.prediction - r.accidents AS erreur,
            CAST(b.accidents AS DOUBLE) AS baseline
        FROM regression_test r JOIN contextes_ml b ON r.milieu = b.milieu AND b.annee = 2023
        ORDER BY r.milieu
    """).cache()
    predicted = models["classification"].transform(testing).cache()
    try:
        regression_metrics = {}
        for name in ("mae", "rmse"):
            evaluator = RegressionEvaluator(labelCol="accidents", metricName=name)
            regression_metrics[name] = evaluator.evaluate(regression)
            regression_metrics[f"baseline_{name}"] = evaluator.setPredictionCol("baseline").evaluate(regression)
        metrics = {}
        evaluator = MulticlassClassificationEvaluator()
        for name in ("accuracy", "f1"):
            metrics[name] = evaluator.setMetricName(name).evaluate(predicted)
        predicted.createOrReplaceTempView("predictions_test")
        confusion = spark.sql("""
            WITH classes AS (SELECT explode(array(0, 1)) AS classe),
            effectifs AS (
                SELECT CAST(label AS INT) AS reelle, CAST(prediction AS INT) AS predite,
                    COUNT(*) AS effectif FROM predictions_test GROUP BY label, prediction
            )
            SELECT a.classe AS reelle, b.classe AS predite, COALESCE(e.effectif, 0) AS effectif
            FROM classes a CROSS JOIN classes b
            LEFT JOIN effectifs e ON e.reelle = a.classe AND e.predite = b.classe
            ORDER BY reelle, predite
        """)
        majority = spark.sql("""
            SELECT label FROM contextes_ml WHERE annee BETWEEN 2021 AND 2023
            GROUP BY label ORDER BY COUNT(*) DESC, label LIMIT 1
        """).first().label
        baseline = testing.selectExpr("*", f"CAST({majority} AS DOUBLE) AS prediction")
        for name in ("accuracy", "f1"):
            metrics[f"baseline_{name}"] = evaluator.setMetricName(name).evaluate(baseline)
        probabilities = []
        for row in predicted.select("annee", "milieu", "label", "prediction", "probability", *RATIOS).orderBy("milieu").collect():
            result = row.asDict()
            result["probabilites"] = result.pop("probability").toArray().tolist()
            probabilities.append({key: float(value) if isinstance(value, Decimal) else value
                                  for key, value in result.items()})
        future = spark.sql("""
            SELECT annee, milieu FROM (SELECT explode(sequence(2025, 2035)) AS annee)
            CROSS JOIN (SELECT explode(array('agglomeration', 'hors_agglomeration')) AS milieu)
        """)
        models["regression_projection"].transform(future).createOrReplaceTempView("projections")
        projections = spark.sql("""
            SELECT annee,
                MAX(CASE WHEN milieu = 'agglomeration' THEN prediction END) AS agglomeration,
                MAX(CASE WHEN milieu = 'hors_agglomeration' THEN prediction END) AS hors_agglomeration,
                SUM(prediction) AS total FROM projections GROUP BY annee ORDER BY annee
        """)
        parameters = {}
        for name in ("regression_test", "regression_projection"):
            fitted = models[name].stages[-1]
            parameters[name] = {"intercept": float(fitted.intercept),
                                "coefficients": fitted.coefficients.toArray().tolist()}
        return {"regression": {"metriques": regression_metrics, "test": records(regression)},
                "classification": {"metriques": metrics, "matrice": records(confusion),
                                   "predictions": probabilities},
                "projections": records(projections), "parametres": parameters,
                "separation": {"annees_entrainement": [2021, 2022, 2023], "annee_test": 2024,
                               "n_entrainement": 6, "n_test": 2,
                               "annees_projection": [2021, 2022, 2023, 2024]}}
    finally:
        regression.unpersist()
        predicted.unpersist()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["collect", "inspect", "simulate", "stream", "analyse", "train"])
    parser.add_argument("--interval", type=float, default=3.0)
    parser.add_argument("--available-now", action="store_true")
    args = parser.parse_args()
    if args.command == "collect":
        download()
    elif args.command == "inspect":
        print(json.dumps(inspect_workbooks(), ensure_ascii=False, indent=2))
    elif args.command == "simulate":
        if args.interval < 0:
            parser.error("--interval doit être positif ou nul")
        simulate(args.interval)
    else:
        spark = spark_session()
        try:
            if args.command == "stream":
                query = start_stream(spark, args.available_now)
                try:
                    query.awaitTermination()
                except KeyboardInterrupt:
                    query.stop()
            elif args.command == "train":
                frame = load_processed(spark)
                train_models(spark, frame)
                # Vérifie également la persistance en rechargeant les modèles.
                print(json.dumps(evaluate_models(spark, frame), ensure_ascii=False, indent=2))
            else:
                print(json.dumps({k: records(v) for k, v in analysis(spark, load_processed(spark)).items()}, ensure_ascii=False, indent=2))
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
