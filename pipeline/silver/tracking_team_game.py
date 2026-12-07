"""bronze/tracking (2015-16) -> silver/tracking_team_game: métricas de movimiento por equipo y partido.

- avg_speed: velocidad media de los jugadores en cancha (pies/s), con momentos deduplicados (PLAN §4.1).
- avg_closest_def_dist_on_shots: distancia media del defensor más cercano al tirador al soltar el balón.
  El registro de tiros va ~2-3 s atrasado respecto al tracking: se buscan los 4 s previos y el lanzamiento es el
  momento en que el balón está más cerca del tirador (en 2015-16 real: balón a ~1 pie, defensor a ~4.9 pies).
- opp_avg_closest_def_dist: lo mismo cuando tira el rival (qué tan encima defiende el equipo).
ponytail: sin pick_and_roll_freq, drives ni paint_touches (requieren detectar posesión); agregar si F3 los necesita.
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

from pipeline.common.paths import table_path
from pipeline.common.spark_session import get_spark

MAX_STEP_S, MAX_SPEED = 0.2, 30.0  # saltos de reloj y velocidades imposibles (ft/s) se descartan
SHOT_LOOKBACK_S = 4  # ponytail: ventana fija; ~23 % de los lanzamientos cae en el borde (4 s), ampliar si importa


def main() -> None:
    spark = get_spark("tracking_team_game")
    everything = spark.read.format("delta").load(table_path("bronze", "tracking"))
    trk = everything.where("team_id > 0")  # jugadores; el balón tiene team_id = -1

    # Velocidad: los eventos repiten momentos; tras ordenar por jugador y tiempo, un duplicado tiene dt = 0.
    w = Window.partitionBy("game_id", "player_id").orderBy("ts_ms")
    step = trk.select(
        "game_id", "team_id",
        ((F.col("ts_ms") - F.lag("ts_ms").over(w)) / 1000).alias("dt"),
        F.hypot(F.col("x") - F.lag("x").over(w), F.col("y") - F.lag("y").over(w)).alias("d"))
    step = step.where((F.col("dt") > 0) & (F.col("dt") <= MAX_STEP_S) & (F.col("d") / F.col("dt") <= MAX_SPEED))
    speed = step.groupBy("game_id", "team_id").agg((F.sum("d") / F.sum("dt")).alias("avg_speed"))

    # Defensor más cercano al lanzamiento: solo los momentos cercanos a cada tiro (los tiros caben en memoria).
    shots = (spark.read.format("delta").load(table_path("bronze", "shots")).where("season = '2015-16'")
             .select("game_id", "period", "game_event_id", F.col("player_id").alias("shooter"),
                     F.col("team_id").alias("shot_team"),
                     F.explode(F.sequence(F.col("minutes_remaining") * 60 + F.col("seconds_remaining"),
                                          F.col("minutes_remaining") * 60 + F.col("seconds_remaining")
                                          + SHOT_LOOKBACK_S)).alias("sec")))
    near = everything.withColumn("sec", F.floor("game_clock").cast("int")).join(
        F.broadcast(shots.select("game_id", "period", "sec").distinct()), ["game_id", "period", "sec"])
    shooter = near.join(F.broadcast(shots), ["game_id", "period", "sec"]) \
        .where(F.col("player_id") == F.col("shooter")) \
        .select("game_id", "ts_ms", "game_event_id", "shot_team", F.col("x").alias("sx"), F.col("y").alias("sy"))
    dist = lambda: F.hypot(F.col("x") - F.col("sx"), F.col("y") - F.col("sy"))
    ball = shooter.join(near.where("team_id = -1").select("game_id", "ts_ms", "x", "y"), ["game_id", "ts_ms"]) \
        .select("game_id", "ts_ms", "game_event_id", dist().alias("ball_dist"))
    closest = shooter.join(near.where("team_id > 0").select("game_id", "ts_ms", "team_id", "x", "y"),
                           ["game_id", "ts_ms"]) \
        .where(F.col("team_id") != F.col("shot_team")) \
        .groupBy("game_id", "shot_team", "game_event_id", "ts_ms").agg(F.min(dist()).alias("closest"))
    per_shot = closest.join(ball, ["game_id", "game_event_id", "ts_ms"]) \
        .groupBy("game_id", "shot_team", "game_event_id").agg(F.min_by("closest", "ball_dist").alias("closest"))
    defense = per_shot.groupBy("game_id", F.col("shot_team").alias("team_id")) \
        .agg(F.avg("closest").alias("avg_closest_def_dist_on_shots"))

    # Base = pares (equipo, rival) de cada partido, así una métrica faltante no borra la fila.
    teams = trk.select("game_id", "team_id").distinct()
    pairs = teams.join(teams.withColumnRenamed("team_id", "opp_team_id"), "game_id") \
        .where(F.col("team_id") != F.col("opp_team_id"))
    opp_def = defense.select("game_id", F.col("team_id").alias("opp_team_id"),
                             F.col("avg_closest_def_dist_on_shots").alias("opp_avg_closest_def_dist"))
    out = pairs.join(speed, ["game_id", "team_id"], "left").join(defense, ["game_id", "team_id"], "left") \
        .join(opp_def, ["game_id", "opp_team_id"], "left")
    out.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
        .save(table_path("silver", "tracking_team_game"))


if __name__ == "__main__":
    main()
