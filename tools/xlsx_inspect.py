"""Minimal stdlib XLSX reader used to inspect the source workbooks offline."""
import zipfile
import re
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta

NS = "{http://schemas.openxmlformats.org/spreadsheetml/2006/main}"
RNS = "{http://schemas.openxmlformats.org/officeDocument/2006/relationships}"
PKG_REL = "{http://schemas.openxmlformats.org/package/2006/relationships}"


def _col_to_idx(ref):
    m = re.match(r"([A-Z]+)", ref)
    n = 0
    for ch in m.group(1):
        n = n * 26 + (ord(ch) - 64)
    return n - 1


class Xlsx:
    def __init__(self, path):
        self.z = zipfile.ZipFile(path)
        self.ss = []
        self._load_shared()
        self.sheets = self._load_sheets()
        self.merges = {}

    def _load_shared(self):
        if "xl/sharedStrings.xml" not in self.z.namelist():
            return
        root = ET.fromstring(self.z.read("xl/sharedStrings.xml"))
        for si in root.findall(f"{NS}si"):
            parts = [t.text or "" for t in si.iter(f"{NS}t")]
            self.ss.append("".join(parts))

    def _load_sheets(self):
        wb = ET.fromstring(self.z.read("xl/workbook.xml"))
        rels = ET.fromstring(self.z.read("xl/_rels/workbook.xml.rels"))
        rmap = {r.get("Id"): r.get("Target") for r in rels.findall(f"{PKG_REL}Relationship")}
        out = []
        for sh in wb.find(f"{NS}sheets").findall(f"{NS}sheet"):
            rid = sh.get(f"{RNS}id")
            target = rmap[rid]
            if not target.startswith("xl/"):
                target = "xl/" + target.lstrip("/")
            out.append((sh.get("name"), target))
        return out

    def read(self, name, max_rows=None):
        target = dict(self.sheets)[name]
        root = ET.fromstring(self.z.read(target))
        sd = root.find(f"{NS}sheetData")
        rows = []
        for r in sd.findall(f"{NS}row"):
            cells = {}
            for c in r.findall(f"{NS}c"):
                ref = c.get("r")
                t = c.get("t")
                v = c.find(f"{NS}v")
                isel = c.find(f"{NS}is")
                if t == "s" and v is not None:
                    val = self.ss[int(v.text)]
                elif t == "inlineStr" and isel is not None:
                    val = "".join(x.text or "" for x in isel.iter(f"{NS}t"))
                elif t == "str" and v is not None:
                    val = v.text
                elif v is not None:
                    try:
                        val = float(v.text)
                        if val == int(val):
                            val = int(val)
                    except (TypeError, ValueError):
                        val = v.text
                else:
                    val = None
                cells[_col_to_idx(ref)] = val
            if cells:
                width = max(cells) + 1
                rows.append((int(r.get("r")), [cells.get(i) for i in range(width)]))
            if max_rows and len(rows) >= max_rows:
                break
        return rows

    def merged_ranges(self, name):
        target = dict(self.sheets)[name]
        root = ET.fromstring(self.z.read(target))
        out = []
        mc = root.find(f"{NS}mergeCells")
        if mc is not None:
            for m in mc.findall(f"{NS}mergeCell"):
                out.append(m.get("ref"))
        return out


def dump(path, sheets=None, max_rows=12):
    x = Xlsx(path)
    print("=" * 100)
    print("FILE:", path)
    print("SHEETS:", [s for s, _ in x.sheets])
    for name, _ in x.sheets:
        if sheets and name not in sheets:
            continue
        rows = x.read(name, max_rows=max_rows)
        print("-" * 100)
        print(f"SHEET: {name!r}  merges={len(x.merged_ranges(name))}")
        for rn, vals in rows:
            print(f"  r{rn}: {vals}")


if __name__ == "__main__":
    import sys
    dump(sys.argv[1],
         sheets=sys.argv[2].split(",") if len(sys.argv) > 2 else None,
         max_rows=int(sys.argv[3]) if len(sys.argv) > 3 else 12)
