"""Interface de consultation ; chaque actualisation exécute les requêtes Spark."""

import json
from threading import Lock

from flask import Flask, render_template

from src.pipeline import CLASSES, RUNTIME, analysis, evaluate_model, load_processed, records, spark_session

app = Flask(__name__)
spark_lock = Lock()
spark = None


@app.get("/")
def index():
    global spark
    with spark_lock:
        if spark is None:
            spark = spark_session()
        try:
            frame = load_processed(spark)
            results = {name: records(table) for name, table in analysis(spark, frame).items()}
            count = frame.count()
        except FileNotFoundError as error:
            return render_template("index.html", error=str(error)), 503
        ml = None
        if (RUNTIME / "model").exists() and any(r["annee"] == 2024 for r in results["par_annee"]):
            ml = evaluate_model(spark, frame)
        progress = [json.loads(path.read_text(encoding="utf-8"))
                    for path in sorted((RUNTIME / "progress").glob("*.json"))]
        return render_template("index.html", results=results, count=count, progress=progress,
                               ml=ml, classes=CLASSES)


if __name__ == "__main__":
    try:
        app.run(host="127.0.0.1", port=5000, debug=False, use_reloader=False)
    finally:
        if spark is not None:
            spark.stop()
