"""API sobre un modelo mínimo escrito a mano: caso feliz, errores y p_a + p_b = 1."""
import json

import pytest
from fastapi.testclient import TestClient

A, B = 1610612737, 1610612738


@pytest.fixture
def client(tmp_path, monkeypatch):
    team = lambda i, abbr, elo, off: {"team_id": i, "name": f"Team {abbr}", "abbreviation": abbr,
                                      "last_game_date": "2025-04-13", "elo_pre": elo, "off_rtg_l10": off,
                                      "off_style_0_prob_l10": 0.8, "off_style_1_prob_l10": 0.2,
                                      "def_style_0_prob_l10": 0.3, "def_style_1_prob_l10": 0.7}
    (tmp_path / "teams.json").write_text(json.dumps([team(A, "ATL", 1600, 115), team(B, "BOS", 1500, 110)]))
    feats = ["diff_elo_pre", "diff_off_rtg_l10", "home", "a_b2b", "b_b2b", "x_style_0_1", "x_style_rev_1_0"]
    (tmp_path / "model.json").write_text(json.dumps({
        "version": "test", "features": feats, "coef": [0.5, 0.2, 0.3, -0.1, 0.1, 0.05, 0.05],
        "mean": [0.0] * 7, "std": [100, 5, 1, 0.3, 0.3, 0.2, 0.2], "intercept": 0.0,
        "styles": {"off": ["o0", "o1"], "def": ["d0", "d1"]}}))
    monkeypatch.setattr("api.main.MODEL_DIR", tmp_path)
    from api.main import app
    with TestClient(app) as c:
        yield c


def test_predict(client):
    r = client.post("/api/v1/predict", json={"team_a": A, "team_b": B, "home": "team_a", "game_date": "2025-10-21"})
    d = r.json()
    assert r.status_code == 200 and d["team_a"]["win_probability"] + d["team_b"]["win_probability"] == pytest.approx(1)
    assert d["team_a"]["win_probability"] > 0.5 and len(d["top_factors"]) == 3
    assert d["styles"]["team_a"] == {"offense": "o0", "defense": "d1"}
    neutral = client.post("/api/v1/predict", json={"team_a": B, "team_b": A, "home": "neutral"}).json()
    assert neutral["team_b"]["win_probability"] < d["team_a"]["win_probability"]  # sin localía baja la ventaja
    assert client.get("/").status_code == 200 and len(client.get("/api/v1/teams").json()) == 2


def test_errores(client):
    assert client.post("/api/v1/predict", json={"team_a": A, "team_b": A, "home": "neutral"}).status_code == 422
    assert client.post("/api/v1/predict", json={"team_a": A, "team_b": 1, "home": "neutral"}).status_code == 404
    assert client.post("/api/v1/predict", json={"team_a": A, "team_b": B, "home": "x"}).status_code == 422
