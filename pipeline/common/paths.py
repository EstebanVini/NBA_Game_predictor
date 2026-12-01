"""Rutas del lakehouse desde conf/settings.yaml."""
import os
from pathlib import Path

import yaml

# __loader__.get_data lee también desde el zip de --py-files en Dataproc, donde read_text() falla.
SETTINGS = yaml.safe_load(__loader__.get_data(str(Path(__file__).parents[2] / "conf" / "settings.yaml")))


def data_root() -> Path:
    """Raíz local (descargas y preprocesado en Python puro). Para Spark usar uri()."""
    # Se lee en cada llamada para que las pruebas puedan fijar DATA_ROOT.
    return Path(os.environ.get("DATA_ROOT", SETTINGS["data_root"]))


def uri(*parts: str) -> str:
    """Ruta para Spark bajo DATA_ROOT; acepta gs://bucket/prefijo (Path colapsaría el '//')."""
    return "/".join([os.environ.get("DATA_ROOT", SETTINGS["data_root"]).rstrip("/"), *parts])


def table_path(layer: str, table: str) -> str:
    return uri(SETTINGS["paths"]["lakehouse"], layer, table)
