"""Mengisi penanda {{metric:...}}, {{table:...}}, {{figure:...}} pada report/laporan.md dari HASIL EKSEKUSI NYATA.

Keluaran: report/laporan_generated.md (tidak menimpa templat).
Penanda yang hasilnya belum ada diganti [BELUM ADA - jalankan tahap ...] sehingga tidak ada angka karangan.
Contoh: python scripts/generate_report.py [--profile dev]
Konversi PDF (opsional): pandoc report/laporan_generated.md -o report/laporan.pdf   atau   "Save as PDF" dari Word/VS Code.
"""
import re
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.cli import parse_args  # noqa: E402
from src.utils import cfg_path, read_json  # noqa: E402

TOKEN = re.compile(r"\{\{(metric|table|figure):([^}]+)\}\}")


def md_table(df: pd.DataFrame, max_rows: int = 25) -> str:
    d = df.head(max_rows).copy()
    d = d.map(lambda v: f"{v:,.4f}".rstrip("0").rstrip(".") if isinstance(v, float) else str(v))
    head = "| " + " | ".join(map(str, d.columns)) + " |"
    sep = "|" + "|".join("---" for _ in d.columns) + "|"
    rows = ["| " + " | ".join(r) + " |" for r in d.values.tolist()]
    note = f"\n\n*(menampilkan {max_rows} dari {len(df)} baris; data lengkap pada CSV)*" if len(df) > max_rows else ""
    return "\n".join([head, sep] + rows) + note


def main() -> int:
    _, cfg = parse_args(__doc__)
    root = cfg_path(cfg, "outputs")
    tmpl = Path(cfg["_root"]) / "report" / "laporan.md"
    text = tmpl.read_text(encoding="utf-8")
    missing = []

    def sub(m):
        kind, key = m.group(1), m.group(2).strip()
        if kind == "metric":
            parts = key.split(".")
            obj = read_json(root / "metrics" / f"{parts[0]}.json")
            for p in parts[1:]:
                obj = obj.get(p) if isinstance(obj, dict) else None
            if obj is None:
                missing.append(key)
                return f"[BELUM ADA - {parts[0]}]"
            return f"{obj:,}" if isinstance(obj, int) and not isinstance(obj, bool) else str(obj)
        if kind == "table":
            f = root / "tables" / f"{key}.csv"
            if not f.exists():
                missing.append(key)
                return f"[BELUM ADA - tabel {key}]"
            return md_table(pd.read_csv(f))
        f = root / "figures" / f"{key}.png"
        if not f.exists():
            missing.append(key)
            return f"[BELUM ADA - gambar {key}]"
        rel = Path("..") / f.relative_to(cfg["_root"])
        return f"![{key}]({rel.as_posix()})"

    out = TOKEN.sub(sub, text)
    if cfg["profile"] == "sample":
        out = "> **PERINGATAN: LAPORAN INI DIHASILKAN DARI DATA SINTETIS (profil sample). JANGAN DIKUMPULKAN.**\n\n" + out
    dest = Path(cfg["_root"]) / "report" / "laporan_generated.md"
    dest.write_text(out, encoding="utf-8")
    print(f"Tersimpan: {dest} | penanda belum terisi: {len(missing)}")
    for k in missing[:20]:
        print("  -", k)
    return 0


if __name__ == "__main__":
    sys.exit(main())
