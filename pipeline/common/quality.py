"""Checks de calidad: fallan con ValueError en vez de escribir una tabla rota."""
from pyspark.sql import functions as F


def check(df, name: str, unique: list = None, not_null: list = (), rows: int = None) -> int:
    """Conteo, unicidad de `unique` y no-nulos en `not_null`; `rows` = conteo exacto esperado. Devuelve el conteo."""
    aggs = [F.count("*").alias("n")] + [F.sum(F.col(c).isNull().cast("int")).alias(c) for c in not_null]
    if unique:
        aggs.append(F.count_distinct(*unique).alias("_distinct"))
    r = df.agg(*aggs).first().asDict()
    errors = [f"{c}: {r[c]} nulos" for c in not_null if r[c]]
    if unique and r["_distinct"] != r["n"]:
        errors.append(f"{unique} no es único: {r['n'] - r['_distinct']} duplicados")
    if rows is not None and r["n"] != rows:
        errors.append(f"{r['n']} filas, se esperaban {rows}")
    if errors:
        raise ValueError(f"{name}: " + "; ".join(errors))
    print(f"{name}: {r['n']} filas OK")
    return r["n"]
