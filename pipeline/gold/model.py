"""gold/matchups -> modelo de probabilidad de victoria, comparación contra baselines y exportación para la API.

- Variables (las mismas que reconstruye la API desde `latest_team_features`): diferencias A − B de cada promedio
  móvil, Elo y descanso; local (+1/−1); back-to-back de cada uno; cruces de estilo
  `x_style_i_j = A ofensivo i × B defensivo j` (y al revés).
- Regresión logística de MLlib; regParam elegido en validación; prueba = 2022-23 a 2024-25 (PLAN §3.1).
- Predicción simétrica: p(A gana) = (p(A,B) + 1 − p(B,A)) / 2.
- Ablación: mismo modelo sin variables de estilo. Baselines: siempre gana el local, Elo.
- Caso de negocio: casino con momios de Elo vs. del modelo (ver `casino`).
"""
import json
import math

import numpy as np
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import Window
from pyspark.sql import functions as F

from pipeline.common.paths import SETTINGS, table_path, uri
from pipeline.common.spark_session import get_spark

VERSION, VIG, REG_GRID = "v1", 0.05, [0.001, 0.01, 0.1, 1.0]
ELO_HOME = 100.0


def feature_columns(cols: list[str]) -> dict:
    """Nombre de variable -> expresión sobre columnas a_/b_ de `gold/matchups`."""
    base = sorted(c[2:] for c in cols if c.startswith("a_") and c not in ("a_won", "a_is_back_to_back"))
    out = {f"diff_{c}": F.col(f"a_{c}") - F.col(f"b_{c}") for c in base}
    out["home"] = F.when(F.col("is_home_a"), 1.0).otherwise(-1.0)
    out["a_b2b"] = F.col("a_is_back_to_back").cast("double")
    out["b_b2b"] = F.col("b_is_back_to_back").cast("double")
    off = sorted(c for c in base if c.startswith("off_style_") and c.endswith("_l10"))
    dfn = sorted(c for c in base if c.startswith("def_style_") and c.endswith("_l10"))
    for o in off:
        for d in dfn:
            i, j = o.split("_")[2], d.split("_")[2]
            out[f"x_style_{i}_{j}"] = F.col(f"a_{o}") * F.col(f"b_{d}")
            out[f"x_style_rev_{i}_{j}"] = F.col(f"b_{o}") * F.col(f"a_{d}")
    return out


def metrics(p: np.ndarray, y: np.ndarray) -> dict:
    p = np.clip(p, 1e-6, 1 - 1e-6)
    order = np.argsort(p)
    ranks = np.empty(len(p))
    ranks[order] = np.arange(1, len(p) + 1)
    pos = y.sum()
    auc = (ranks[y == 1].sum() - pos * (pos + 1) / 2) / (pos * (len(y) - pos))
    bins = np.minimum((p * 10).astype(int), 9)
    ece = sum(abs(p[bins == b].mean() - y[bins == b].mean()) * (bins == b).mean() for b in range(10) if (bins == b).any())
    return {"accuracy": float(((p > 0.5) == y).mean()), "log_loss": float(-np.mean(y * np.log(p) + (1 - y) * np.log(1 - p))),
            "brier": float(np.mean((p - y) ** 2)), "auc": float(auc), "ece": float(ece), "games": int(len(y))}


def casino(p_house: np.ndarray, p_bettor: np.ndarray, won: np.ndarray, vig: float = VIG) -> dict:
    """El casino publica momio decimal 1 / (p × (1 + vig)) para cada lado; el apostador apuesta 1 unidad al lado
    donde su probabilidad × momio > 1. Devuelve la ganancia del casino (positiva = gana el casino)."""
    pnl, bets = 0.0, 0
    for ph, pb, y in zip(p_house, p_bettor, won):
        for side_p_house, side_p_bettor, side_won in ((ph, pb, y), (1 - ph, 1 - pb, 1 - y)):
            odds = 1 / (side_p_house * (1 + vig))
            if side_p_bettor * odds > 1:
                bets += 1
                pnl += 1 - odds * side_won
    return {"bets": bets, "casino_pnl_units": round(float(pnl), 1),
            "casino_margin_pct": round(float(100 * pnl / max(bets, 1)), 2)}


def write_text(spark, path: str, text: str) -> None:
    p = spark._jvm.org.apache.hadoop.fs.Path(path)
    out = p.getFileSystem(spark._jsc.hadoopConfiguration()).create(p, True)
    out.write(bytearray(text.encode()))
    out.close()


def main() -> None:
    spark = get_spark("gold_model")
    read = lambda layer, t: spark.read.format("delta").load(table_path(layer, t))
    m = read("gold", "matchups")
    feats = feature_columns(m.columns)
    no_style = [k for k in feats if "style" not in k]
    data = m.select("game_id", "season", "game_date", "team_id_a", "team_id_b", "is_home_a",
                    F.col("a_won").cast("double").alias("label"), "a_elo_pre", "b_elo_pre",
                    *[e.alias(k) for k, e in feats.items()])
    total = data.count()
    data = data.na.drop().cache()  # primeros partidos de cada franquicia (sin historia) y partidos sin estilo
    s = SETTINGS["splits"]
    split = lambda name: data.where(F.col("season").between(*s[name]))
    train, val, test = split("train"), split("val"), split("test")

    def fit(cols, reg):
        return Pipeline(stages=[VectorAssembler(inputCols=cols, outputCol="raw"),
                                StandardScaler(inputCol="raw", outputCol="features", withMean=True),
                                LogisticRegression(regParam=reg, maxIter=200)]).fit(train)

    def predict(model, df):
        """Probabilidad simétrica por fila (A, B) usando también la fila espejo (B, A)."""
        p = model.transform(df).select("game_id", "team_id_a", vector_to_array("probability")[1].alias("p"))
        mirror = p.select("game_id", F.col("team_id_a").alias("team_id_b"), F.col("p").alias("p_mirror"))
        return p.join(mirror, "game_id").where("team_id_a != team_id_b") \
            .select("game_id", "team_id_a", ((F.col("p") + 1 - F.col("p_mirror")) / 2).alias("p"))

    def evaluate(model, df):
        pdf = predict(model, df).join(df.select("game_id", "team_id_a", "label"), ["game_id", "team_id_a"]).toPandas()
        return metrics(pdf.p.to_numpy(), pdf.label.to_numpy())

    runs = {}
    for name, cols in (("modelo", list(feats)), ("sin_estilos", no_style)):
        scores = {reg: evaluate(fit(cols, reg), val)["log_loss"] for reg in REG_GRID}
        reg = min(scores, key=scores.get)
        model = fit(cols, reg)
        runs[name] = (model, cols, reg)
        print(f"MODEL {name}: regParam={reg} (log loss validación {scores})")

    # Predicciones de prueba con baselines, para métricas, caso de negocio y notebook.
    model = runs["modelo"][0]
    preds = (predict(model, test).withColumnRenamed("p", "p_model")
             .join(predict(runs["sin_estilos"][0], test).withColumnRenamed("p", "p_no_style"), ["game_id", "team_id_a"])
             .join(test.select("game_id", "team_id_a", "team_id_b", "season", "game_date", "is_home_a", "label",
                               "a_elo_pre", "b_elo_pre"), ["game_id", "team_id_a"])
             .withColumn("p_elo", 1 / (1 + F.pow(10.0, -(F.col("a_elo_pre") - F.col("b_elo_pre")
                                                       + F.when(F.col("is_home_a"), ELO_HOME).otherwise(-ELO_HOME)) / 400)))
             .drop("a_elo_pre", "b_elo_pre"))
    preds.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(table_path("gold", "predictions"))
    pdf = preds.toPandas()
    y = pdf.label.to_numpy()
    home_rate = train.where("is_home_a").agg(F.avg("label")).first()[0]
    results = {
        "modelo": metrics(pdf.p_model.to_numpy(), y),
        "sin_estilos": metrics(pdf.p_no_style.to_numpy(), y),
        "elo": metrics(pdf.p_elo.to_numpy(), y),
        "siempre_local": metrics(np.where(pdf.is_home_a, home_rate, 1 - home_rate), y),
    }
    for k, v in results.items():
        print(f"MODEL prueba {k}: " + " · ".join(f"{m_}={x:.4f}" if isinstance(x, float) else f"{m_}={x}"
                                                 for m_, x in v.items()))
    # Una fila por partido (la del local) para el casino.
    home = pdf[pdf.is_home_a]
    case = {"casino_elo_vs_apostador_modelo": casino(home.p_elo.to_numpy(), home.p_model.to_numpy(), home.label.to_numpy()),
            "casino_modelo_vs_apostador_elo": casino(home.p_model.to_numpy(), home.p_elo.to_numpy(), home.label.to_numpy())}
    for k, v in case.items():
        print(f"CASE {k}: {v}")

    # Exportación para la API (sin Spark): coeficientes en escala estandarizada + medias y desviaciones.
    stages = model.stages
    scaler, lr = stages[1], stages[2]
    catalog = read("silver", "style_catalog").orderBy("side", "style").collect()
    g = read("bronze", "games")
    names = (g.select(F.col("team_id_home").alias("id"), F.col("team_abbreviation_home").alias("abbreviation"),
                      F.col("team_name_home").alias("name"), "game_date")
             .union(g.select("team_id_away", "team_abbreviation_away", "team_name_away", "game_date")))
    names = names.withColumn("rn", F.row_number().over(Window.partitionBy("id").orderBy(F.desc("game_date")))) \
        .where("rn = 1").drop("rn", "game_date")
    latest = read("gold", "latest_team_features").join(names.withColumnRenamed("id", "team_id"), "team_id", "left")
    teams = [{k: (v.isoformat() if hasattr(v, "isoformat") else v) for k, v in r.asDict().items()}
             for r in latest.collect()]
    meta = {
        "version": VERSION, "features": runs["modelo"][1], "reg_param": runs["modelo"][2],
        "mean": list(scaler.mean), "std": list(scaler.std), "coef": list(lr.coefficients), "intercept": lr.intercept,
        "elo_home": ELO_HOME, "splits": s, "test_metrics": results, "business_case": case,
        # Nombres legibles de settings si corresponden al catálogo actual; si no, los automáticos.
        "styles": {side: (SETTINGS.get("style_names", {}).get(side)
                          if len(SETTINGS.get("style_names", {}).get(side, [])) == sum(r.side == side for r in catalog)
                          else [r.label for r in catalog if r.side == side]) for side in ("off", "def")},
        "rows": {"matchups": total, "used": data.count()},
    }
    write_text(spark, uri(SETTINGS["paths"]["models"], VERSION, "model.json"), json.dumps(meta, indent=1))
    write_text(spark, uri(SETTINGS["paths"]["models"], VERSION, "teams.json"),
               json.dumps(teams, indent=1, default=lambda x: None if isinstance(x, float) and math.isnan(x) else x))
    write_text(spark, uri(SETTINGS["paths"]["models"], VERSION, "predictions.csv"), pdf.to_csv(index=False))
    print(f"MODEL exportado: {uri(SETTINGS['paths']['models'], VERSION)} ({len(teams)} equipos)")


if __name__ == "__main__":
    main()
