"""SportVU .7z (un JSON gigante por partido) -> JSONL con un evento por línea.

Uso: python -m pipeline.bronze.preprocess_sportvu [dir_entrada] [dir_salida] [procesos]
"""
import json
import resource
import sys
import tempfile
import time
from multiprocessing import Pool
from pathlib import Path

import py7zr

from pipeline.common.paths import data_root

# Pico medido ~1.0 GB RSS por worker (partido ~100 MB). La VM de Docker Desktop tiene 7.4 GB y con 6 workers
# el OOM mata un worker y Pool se cuelga; 3 es seguro. Subir si se amplía la memoria de Docker.
WORKERS = 3


def convert(args: tuple[Path, Path]) -> tuple[str, str, int]:
    """Devuelve (nombre, 'ok'|'skip'|'fail', pico_rss_kb)."""
    src, out_dir = args
    try:
        with py7zr.SevenZipFile(src) as z:
            names = z.getnames()
            # El JSON interno se llama <game_id>.json, así se puede saltar sin descomprimir.
            out = out_dir / f"{Path(names[0]).stem}.jsonl"
            if out.exists():
                return src.name, "skip", 0
            # Temporal en el mismo disco de salida; se borra al salir del with.
            with tempfile.TemporaryDirectory(dir=out_dir, prefix=".tmp_") as tmp:
                z.extractall(tmp)
                with open(Path(tmp) / names[0]) as f:
                    game = json.load(f)
                tmp_out = out.with_suffix(".jsonl.tmp")
                with open(tmp_out, "w") as f:
                    for ev in game["events"]:
                        row = {"gameid": game["gameid"], "gamedate": game["gamedate"], **ev}
                        f.write(json.dumps(row, separators=(",", ":")) + "\n")
                tmp_out.rename(out)
        return src.name, "ok", resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    except Exception as e:  # archivo corrupto: registrar y seguir con el lote
        print(f"FALLO {src.name}: {e!r}", file=sys.stderr)
        return src.name, "fail", 0


def main(in_dir: Path, out_dir: Path, workers: int = WORKERS) -> dict[str, int]:
    out_dir.mkdir(parents=True, exist_ok=True)
    t0 = time.time()
    files = [(p, out_dir) for p in sorted(in_dir.glob("*.7z"))]
    # maxtasksperchild=1: el RSS se libera tras cada partido.
    with Pool(workers, maxtasksperchild=1) as pool:
        results = pool.map(convert, files, chunksize=1)
    counts = {s: sum(r[1] == s for r in results) for s in ("ok", "skip", "fail")}
    peak_mb = max((r[2] for r in results), default=0) / 1024
    print(f"OK={counts['ok']} saltados={counts['skip']} fallidos={counts['fail']} "
          f"pico_rss_worker={peak_mb:.0f}MB tiempo={time.time() - t0:.1f}s")
    return counts


if __name__ == "__main__":
    src = Path(sys.argv[1]) if len(sys.argv) > 1 else data_root() / "raw" / "sportvu"
    dst = Path(sys.argv[2]) if len(sys.argv) > 2 else data_root() / "raw" / "sportvu_jsonl"
    main(src, dst, int(sys.argv[3]) if len(sys.argv) > 3 else WORKERS)
