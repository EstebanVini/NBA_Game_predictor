from pipeline.bronze.download import parse_index, wanted_names

TEXT = "nbastats_1996=https://x/a.tar.xz\nshotdetail_po_2024=https://x/b.tar.xz\nlinea basura\n"


def test_parse_y_seleccion():
    idx = parse_index(TEXT)
    assert idx == {"nbastats_1996": "https://x/a.tar.xz", "shotdetail_po_2024": "https://x/b.tar.xz"}
    names = wanted_names()
    assert len(names) == 4 * 29 and "nbastats_po_2024" in names and "nbastats_2025" not in names
    assert [n for n in names if n in idx] == ["nbastats_1996", "shotdetail_po_2024"]
