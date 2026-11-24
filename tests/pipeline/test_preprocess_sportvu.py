import json

import py7zr

from pipeline.bronze.preprocess_sportvu import main


def test_convert_and_idempotent(tmp_path):
    src, out = tmp_path / "in", tmp_path / "out"
    src.mkdir()
    game = {"gameid": "0021500001", "gamedate": "2015-10-27",
            "events": [{"eventId": "1", "visitor": {}, "home": {}, "moments": [[1, 0, 720.0, 24.0, None, []]]},
                       {"eventId": "2", "visitor": {}, "home": {}, "moments": []}]}
    (tmp_path / "0021500001.json").write_text(json.dumps(game))
    with py7zr.SevenZipFile(src / "g.7z", "w") as z:
        z.write(tmp_path / "0021500001.json", "0021500001.json")
    (src / "bad.7z").write_bytes(b"no es un 7z")

    assert main(src, out, workers=2) == {"ok": 1, "skip": 0, "fail": 1}
    lines = [json.loads(x) for x in (out / "0021500001.jsonl").read_text().splitlines()]
    assert len(lines) == 2 and all(r["gameid"] == "0021500001" and "moments" in r for r in lines)
    assert not list(out.glob(".tmp_*")) and not list(out.glob("*.tmp"))
    assert main(src, out, workers=2) == {"ok": 0, "skip": 1, "fail": 1}
