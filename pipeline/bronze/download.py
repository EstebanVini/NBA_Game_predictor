"""Descarga las fuentes crudas a /data/raw (idempotente).

Uso: python -m pipeline.bronze.download [nba_data|sportvu|kaggle ...]
"""
import base64
import json
import os
import shutil
import sys
import tarfile
import time
import urllib.parse
import urllib.request
import zipfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from pipeline.common.paths import data_root

NBA_INDEX = "https://raw.githubusercontent.com/shufinskiy/nba_data/main/list_data.txt"
KAGGLE_URL = "https://www.kaggle.com/api/v1/datasets/download/wyattowalsh/basketball"
PREFIXES = ["nbastats", "nbastats_po", "shotdetail", "shotdetail_po"]
YEARS = range(1996, 2025)
THREADS = 5
GAMELOG_URL = ("https://stats.nba.com/stats/leaguegamelog?Counter=0&Direction=ASC&LeagueID=00"
               "&PlayerOrTeam=T&Season={season}&SeasonType={stype}&Sorter=DATE")
# stats.nba.com deja colgada la conexión si faltan cabeceras de navegador.
NBA_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Referer": "https://www.nba.com/", "Origin": "https://www.nba.com", "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-US,en;q=0.9", "Connection": "keep-alive",
    "Sec-Fetch-Site": "same-site", "Sec-Fetch-Mode": "cors", "Sec-Fetch-Dest": "empty",
}


def parse_index(text: str) -> dict:
    """Líneas `nombre=url` -> {nombre: url}."""
    return dict(l.strip().split("=", 1) for l in text.splitlines() if "=" in l)


def wanted_names() -> list:
    return [f"{p}_{y}" for p in PREFIXES for y in YEARS]


def fetch(url: str, dest: Path, headers: dict = None) -> None:
    """Descarga a archivo temporal y renombra, para no dejar archivos a medias."""
    tmp = dest.with_name(dest.name + ".part")
    req = urllib.request.Request(url, headers=headers or {})
    with urllib.request.urlopen(req, timeout=120) as r, open(tmp, "wb") as f:
        shutil.copyfileobj(r, f)
    tmp.replace(dest)


def run_parallel(fn, items) -> None:
    with ThreadPoolExecutor(THREADS) as ex:
        list(ex.map(fn, items))  # propaga la primera excepción


def nba_data() -> None:
    out = data_root() / "raw" / "nba_data"
    out.mkdir(parents=True, exist_ok=True)
    index = parse_index(urllib.request.urlopen(NBA_INDEX, timeout=60).read().decode())
    names = [n for n in wanted_names() if n in index]
    print("nba_data: faltan en el índice:", [n for n in wanted_names() if n not in index])

    def one(name):
        csv = out / f"{name}.csv"
        if csv.exists():
            return
        tar = out / f"{name}.tar.xz"
        fetch(index[name], tar)
        with tarfile.open(tar) as t:
            member = next(m for m in t.getmembers() if m.name.endswith(".csv"))
            tmp = csv.with_name(csv.name + ".part")
            with t.extractfile(member) as src, open(tmp, "wb") as dst:
                shutil.copyfileobj(src, dst)
            tmp.replace(csv)
        tar.unlink()
        print("ok", name)

    run_parallel(one, names)


def sportvu() -> None:
    out = data_root() / "raw" / "sportvu"
    out.mkdir(parents=True, exist_ok=True)
    lines = (data_root() / "raw" / "sportvu_index.txt").read_text().split()
    items = list(zip(map(int, lines[::2]), lines[1::2]))

    def one(item):
        size, url = item
        dest = out / url.rsplit("/", 1)[1]
        if dest.exists() and dest.stat().st_size == size:
            return
        fetch(url, dest)
        print("ok", dest.name)

    run_parallel(one, items)


def kaggle_auth():
    """Header Authorization: token KGAT (Bearer) o usuario/key (Basic); None si no hay credenciales."""
    token = os.environ.get("KAGGLE_API") or os.environ.get("KAGGLE_API_TOKEN")
    if token:
        return f"Bearer {token}"
    user, key = os.environ.get("KAGGLE_USERNAME"), os.environ.get("KAGGLE_KEY")
    cfg = Path.home() / ".kaggle" / "kaggle.json"
    if not (user and key) and cfg.exists():
        c = json.loads(cfg.read_text())
        user, key = c["username"], c["key"]
    if user and key:
        return "Basic " + base64.b64encode(f"{user}:{key}".encode()).decode()


def kaggle() -> None:
    auth = kaggle_auth()
    if not auth:
        print("AVISO kaggle: sin credenciales (KAGGLE_API, KAGGLE_USERNAME/KAGGLE_KEY o ~/.kaggle/kaggle.json); se omite")
        return
    out = data_root() / "raw" / "kaggle"
    out.mkdir(parents=True, exist_ok=True)
    if any(out.glob("*.sqlite")) or any(out.glob("*.csv")):
        return  # ya descomprimido
    zpath = out / "basketball.zip"
    fetch(KAGGLE_URL, zpath, {"Authorization": auth})
    with zipfile.ZipFile(zpath) as z:
        z.extractall(out)
    zpath.unlink()


def nba_gamelog() -> None:
    """LeagueGameLog por temporada y tipo: cubre los huecos de Kaggle (2012-13, 2023-24, 2024-25, algunos playoffs)."""
    out = data_root() / "raw" / "nba_gamelog"
    out.mkdir(parents=True, exist_ok=True)
    for y in YEARS:
        for stype in ("Regular Season", "Playoffs"):
            season = f"{y}-{(y + 1) % 100:02d}"
            dest = out / f"{season}_{stype.replace(' ', '_')}.json"
            if dest.exists():
                continue
            fetch(GAMELOG_URL.format(season=season, stype=urllib.parse.quote(stype)), dest, NBA_HEADERS)
            print("ok", dest.name)
            time.sleep(1)  # cortesía con stats.nba.com


SOURCES = {"nba_data": nba_data, "sportvu": sportvu, "kaggle": kaggle, "nba_gamelog": nba_gamelog}

if __name__ == "__main__":
    for s in sys.argv[1:] or SOURCES:
        SOURCES[s]()
