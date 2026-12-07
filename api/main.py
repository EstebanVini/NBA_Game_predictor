"""API de predicción (sin Spark, PLAN §3.3): lee `model.json` y `teams.json` exportados por `pipeline.gold.model`.

Uso: copiar gs://…/nba/models/v1/*.json a data/models/v1/ y `uvicorn api.main:app --port 8000`.
"""
import json
import math
import os
from contextlib import asynccontextmanager
from datetime import date
from pathlib import Path
from typing import Literal

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from pydantic import BaseModel

MODEL_DIR = Path(os.environ.get("MODEL_DIR", Path(__file__).parents[1] / "data" / "models" / "v1"))
MAX_REST = 10
NAMES = {
    "won": "% de victorias", "off_rtg": "eficiencia ofensiva", "def_rtg": "eficiencia defensiva (puntos permitidos)",
    "pace": "ritmo", "fg3a_rate": "proporción de triples", "rim_fga_rate": "tiros en la zona restringida",
    "midrange_fga_rate": "tiros de media distancia", "ftr": "tiros libres por tiro", "tov_rate": "pérdidas",
    "oreb_rate": "rebote ofensivo", "dreb_rate": "rebote defensivo", "ast_rate": "asistencias",
    "opp_fg3a_rate": "triples que permite", "opp_fg3_pct": "% de triples que permite",
    "opp_rim_fg_pct": "% en la zona restringida que permite", "opp_tov_rate": "pérdidas que fuerza",
    "elo_pre": "rating Elo", "rest_days": "días de descanso",
}
state: dict = {}


@asynccontextmanager
async def lifespan(_: FastAPI):
    try:
        state["model"] = json.loads((MODEL_DIR / "model.json").read_text())
        state["teams"] = {t["team_id"]: t for t in json.loads((MODEL_DIR / "teams.json").read_text())}
    except FileNotFoundError:
        pass  # /health y /predict responden 503 hasta que existan los archivos
    yield


app = FastAPI(title="NBA Game Predictor", lifespan=lifespan)


class PredictRequest(BaseModel):
    team_a: int
    team_b: int
    home: Literal["team_a", "team_b", "neutral"]
    game_date: date | None = None


def describe(feature: str, a: str, b: str) -> str:
    m = state["model"]["styles"]
    if feature.startswith("x_style_"):
        rev, (i, j) = "rev" in feature, map(int, feature.split("_")[-2:])
        off, dfn = (b, a) if rev else (a, b)
        return f"Ofensiva de {off} ({m['off'][i]}) contra defensa de {dfn} ({m['def'][j]})"
    if feature == "home":
        return "Ventaja de local"
    if feature in ("a_b2b", "b_b2b"):
        return f"{a if feature == 'a_b2b' else b} juega en días consecutivos"
    name = feature.removeprefix("diff_")
    if "_style_" in name:
        side, i, n = name.split("_")[0], int(name.split("_")[2]), name.rsplit("_l", 1)[1]
        return f"Estilo {'ofensivo' if side == 'off' else 'defensivo'} '{m[side][i]}' (últimos {n}): {a} vs {b}"
    base, _, n = name.rpartition("_l")
    if not base:
        return f"{NAMES.get(name, name)}: {a} vs {b}"
    return f"{NAMES.get(base, base)} (últimos {n} partidos): {a} vs {b}"


def row(a: dict, b: dict, home: float, rest_a: int, rest_b: int) -> dict:
    """Variables del modelo para (A, B); misma definición que `pipeline.gold.model.feature_columns`."""
    a, b = {**a, "rest_days": rest_a}, {**b, "rest_days": rest_b}
    out = {}
    for f in state["model"]["features"]:
        if f.startswith("diff_"):
            out[f] = a[f[5:]] - b[f[5:]]
        elif f == "home":
            out[f] = home
        elif f in ("a_b2b", "b_b2b"):
            out[f] = float((rest_a if f == "a_b2b" else rest_b) == 1)
        else:  # x_style[_rev]_i_j
            i, j = f.split("_")[-2:]
            o, d = (b, a) if "_rev_" in f else (a, b)
            out[f] = o[f"off_style_{i}_prob_l10"] * d[f"def_style_{j}_prob_l10"]
    return out


def logit_parts(x: dict) -> tuple[float, dict]:
    m = state["model"]
    parts = {f: c * ((x[f] - mu) / sd if sd else 0.0)
             for f, c, mu, sd in zip(m["features"], m["coef"], m["mean"], m["std"])}
    return m["intercept"] + sum(parts.values()), parts


def odds(p: float) -> dict:
    return {"decimal": round(1 / p, 2), "american": round(-100 * p / (1 - p) if p >= 0.5 else 100 * (1 - p) / p)}


def style(t: dict, side: str) -> str:
    labels = state["model"]["styles"][side]
    probs = [t.get(f"{side}_style_{i}_prob_l10") or 0 for i in range(len(labels))]
    return labels[max(range(len(labels)), key=probs.__getitem__)] if labels else ""


@app.get("/api/v1/health")
def health():
    if "model" not in state:
        raise HTTPException(503, f"modelo no cargado: faltan archivos en {MODEL_DIR}")
    return {"status": "ok", "model_version": state["model"]["version"], "teams": len(state["teams"])}


@app.get("/api/v1/teams")
def teams():
    health()
    return sorted(({"id": t["team_id"], "name": t["name"], "abbreviation": t["abbreviation"]}
                   for t in state["teams"].values()), key=lambda t: t["name"] or "")


@app.post("/api/v1/predict")
def predict(req: PredictRequest):
    health()
    if req.team_a == req.team_b:
        raise HTTPException(422, "team_a y team_b deben ser distintos")
    missing = [t for t in (req.team_a, req.team_b) if t not in state["teams"]]
    if missing:
        raise HTTPException(404, f"equipo inexistente: {missing}")
    a, b = state["teams"][req.team_a], state["teams"][req.team_b]
    day = req.game_date or date.today()
    rest = lambda t: max(0, min(MAX_REST, (day - date.fromisoformat(t["last_game_date"])).days))
    home = {"team_a": 1.0, "team_b": -1.0, "neutral": 0.0}[req.home]
    z_ab, parts = logit_parts(row(a, b, home, rest(a), rest(b)))
    z_ba, _ = logit_parts(row(b, a, -home, rest(b), rest(a)))
    sig = lambda z: 1 / (1 + math.exp(-z))
    p_a = (sig(z_ab) + 1 - sig(z_ba)) / 2  # simétrico, como en la evaluación
    top = sorted(parts.items(), key=lambda kv: -abs(kv[1]))[:3]
    team = lambda t, p: {"id": t["team_id"], "name": t["name"], "abbreviation": t["abbreviation"],
                         "win_probability": round(p, 4), "fair_odds": odds(p)}
    return {
        "team_a": team(a, p_a), "team_b": team(b, 1 - p_a),
        "top_factors": [{"feature": f, "description": describe(f, a["abbreviation"], b["abbreviation"]),
                         "impact": round(v, 3), "favors": "team_a" if v > 0 else "team_b"} for f, v in top],
        "styles": {k: {"offense": style(t, "off"), "defense": style(t, "def")} for k, t in (("team_a", a), ("team_b", b))},
        "features_as_of": max(a["last_game_date"], b["last_game_date"]),
        "model_version": state["model"]["version"],
    }


@app.get("/")
def index():
    return FileResponse(Path(__file__).parent / "static" / "index.html")
