"""Rutas del lakehouse desde conf/settings.yaml."""
import os
from pathlib import Path

import yaml

SETTINGS = yaml.safe_load((Path(__file__).parents[2] / "conf" / "settings.yaml").read_text())


def data_root() -> Path:
    # Se lee en cada llamada para que las pruebas puedan fijar DATA_ROOT.
    return Path(os.environ.get("DATA_ROOT", SETTINGS["data_root"]))


def table_path(layer: str, table: str) -> str:
    return str(data_root() / SETTINGS["paths"]["lakehouse"] / layer / table)
