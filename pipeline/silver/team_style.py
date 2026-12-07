"""silver/team_game (+ tracking 2015-16) -> silver/team_style y silver/style_catalog (PLAN Fase 3).

1. Estilos = clusters KMeans (k por silhouette) sobre 2015-16 con métricas PBP + tracking, ofensiva y defensiva
   por separado. Solo métricas de *cómo* juega un equipo (proporciones, ritmo), no de eficiencia ni del resultado.
2. Clasificador multinomial que predice el estilo solo con PBP (accuracy con validación cruzada en 2015-16).
3. Se aplica a todas las temporadas: probabilidad de cada estilo por equipo-partido. Describe el MISMO partido:
   en gold solo entra como promedio de partidos anteriores (PLAN §3.1).
"""
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator, MulticlassClassificationEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder
from pyspark.sql import functions as F

from pipeline.common.paths import table_path
from pipeline.common.spark_session import get_spark

SEASON, SEED, K_RANGE = "2015-16", 42, range(4, 9)
KEYS = ["game_id", "team_id"]
# lado -> (métricas PBP, métricas de tracking)
SIDES = {
    "off": (["pace", "fg3a_rate", "corner3_fga_rate", "rim_fga_rate", "midrange_fga_rate", "ftr", "tov_rate",
             "oreb_rate", "ast_rate"], ["avg_speed", "avg_closest_def_dist_on_shots"]),
    "def": (["opp_fg3a_rate", "opp_corner3_fga_rate", "opp_rim_fga_rate", "opp_midrange_fga_rate", "opp_ftr",
             "opp_tov_rate", "dreb_rate", "opp_ast_rate"], ["opp_avg_closest_def_dist"]),
}


def scaled(cols: list[str]) -> list:
    return [VectorAssembler(inputCols=cols, outputCol="raw"),
            StandardScaler(inputCol="raw", outputCol="features", withMean=True)]


def label(center, cols: list[str], k: int) -> str:
    """Nombre automático: las 2 métricas más alejadas del promedio (en desviaciones estándar)."""
    top = sorted(zip(center, cols), key=lambda t: -abs(t[0]))[:2]
    return f"{k}: " + ", ".join(f"{c} {'↑' if z > 0 else '↓'}" for z, c in top)


def fit_side(side: str, train, everything, abbr):
    pbp, trk = SIDES[side]
    cols = pbp + trk
    x = Pipeline(stages=scaled(cols)).fit(train).transform(train).cache()
    models = {k: KMeans(k=k, seed=SEED).fit(x) for k in K_RANGE}
    sil = {k: ClusteringEvaluator().evaluate(m.transform(x)) for k, m in models.items()}
    k = max(sil, key=sil.get)  # ponytail: k solo por silhouette; fijarlo a mano si los estilos no se leen bien
    styled = models[k].transform(x).withColumn("style", F.col("prediction").cast("double"))
    names = [label(c, cols, i) for i, c in enumerate(models[k].clusterCenters())]

    clf = CrossValidator(
        estimator=Pipeline(stages=scaled(pbp) + [LogisticRegression(labelCol="style", family="multinomial")]),
        estimatorParamMaps=ParamGridBuilder().build(), numFolds=5, seed=SEED,
        evaluator=MulticlassClassificationEvaluator(labelCol="style", metricName="accuracy"),
    ).fit(styled.select(*KEYS, *pbp, "style"))
    acc = clf.avgMetrics[0]

    p = F.col("p")
    out = (clf.bestModel.transform(everything.na.drop(subset=pbp))
           .select(*KEYS, vector_to_array("probability").alias("p"), F.col("prediction").cast("int").alias("i"))
           .select(*KEYS, *[p[i].alias(f"{side}_style_{i}_prob") for i in range(k)],
                   F.element_at(F.array(*map(F.lit, names)), F.col("i") + 1).alias(f"{side}_style_label")))

    counts = styled.join(abbr, "team_id", "left").groupBy("style", "team").count()
    catalog = []
    for i, (name, center) in enumerate(zip(names, models[k].clusterCenters())):
        rows = counts.where(F.col("style") == i).orderBy(F.desc("count")).collect()
        catalog.append((side, i, name, sum(r["count"] for r in rows), [r.team for r in rows[:3]],
                        dict(zip(cols, map(float, center))), float(sil[k]), float(acc)))
    print(f"STYLES {side} silhouette: { {kk: round(v, 3) for kk, v in sil.items()} } -> k={k}")
    print(f"STYLES {side} cv_accuracy (solo PBP): {acc:.3f}")
    for c in catalog:
        print(f"STYLES {side} {c[2]} · {c[3]} equipo-partidos · ej. {c[4]}")
    return out, catalog


def main() -> None:
    spark = get_spark("team_style")
    read = lambda layer, t: spark.read.format("delta").load(table_path(layer, t))
    tg = read("silver", "team_game")
    train = tg.where(F.col("season") == SEASON).join(read("silver", "tracking_team_game").drop("opp_team_id"), KEYS) \
        .na.drop(subset=[c for pbp, trk in SIDES.values() for c in pbp + trk])
    g = read("bronze", "games")
    g = g.where(F.col("season") == SEASON)
    abbr = (g.select(F.col("team_id_home").alias("team_id"), F.col("team_abbreviation_home").alias("team"))
            .union(g.select("team_id_away", "team_abbreviation_away")).dropDuplicates(["team_id"]))

    out, catalog = tg.select(*KEYS, "season", "game_date"), []
    for side in SIDES:
        probs, cat = fit_side(side, train, tg, abbr)
        out, catalog = out.join(probs, KEYS, "left"), catalog + cat
    out.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
        .partitionBy("season").save(table_path("silver", "team_style"))
    spark.createDataFrame(catalog, "side string, style int, label string, team_games bigint, examples array<string>, "
                                   "center_z map<string,double>, silhouette double, cv_accuracy double") \
        .write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
        .save(table_path("silver", "style_catalog"))
    print(f"STYLES team_style: {out.count()} filas; sin probabilidades (métricas nulas): "
          f"{out.where(F.col('off_style_label').isNull()).count()}")


if __name__ == "__main__":
    main()
