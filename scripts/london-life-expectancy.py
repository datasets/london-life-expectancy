"""Rebuild data/life-expectancy-by-borough.csv from the Office for National Statistics (standard library only).

Takes table 1 of "Life expectancy for local areas of Great Britain" and keeps the London boroughs, the English
regions and the nations, at birth and at 65. The source workbook is about 35 MB.
The three older files (1991-93 to 2016-18, from the London Datastore) are fixed and are not touched.
"""
import csv
import io
import json
import re
import time
import urllib.parse
import urllib.request
import zipfile
from pathlib import Path
from xml.etree import ElementTree

ONS = "https://www.ons.gov.uk"
DATASET = "/peoplepopulationandcommunity/healthandsocialcare/healthandlifeexpectancies/datasets/lifeexpectancyforlocalareasofgreatbritain"
UA = "datahub-commons-refresh/1.0 (+https://github.com/datasets; hello@datahub.io)"
OUT = Path(__file__).resolve().parent.parent / "data" / "life-expectancy-by-borough.csv"
M = "{http://schemas.openxmlformats.org/spreadsheetml/2006/main}"
REL = "{http://schemas.openxmlformats.org/officeDocument/2006/relationships}id"
AGES = {"<1": 0, "65 to 69": 65}


def get(url):
    time.sleep(3)  # ONS limits the rate of requests
    request = urllib.request.Request(url, headers={"User-Agent": UA})
    with urllib.request.urlopen(request, timeout=300) as response:
        return response.read()


def rows(book, title):
    """Yield each row of a worksheet as {column letters: text}, reading the sheet as a stream."""
    strings = ["".join(t.text or "" for t in si.iter(M + "t"))
               for si in ElementTree.fromstring(book.read("xl/sharedStrings.xml"))]
    links = {r.get("Id"): r.get("Target") for r in ElementTree.fromstring(book.read("xl/_rels/workbook.xml.rels"))}
    path = {s.get("name").strip(): links[s.get(REL)]
            for s in ElementTree.fromstring(book.read("xl/workbook.xml")).iter(M + "sheet")}[title].lstrip("/")
    with book.open(path if path.startswith("xl/") else "xl/" + path) as f:
        for _, row in ElementTree.iterparse(f):
            if row.tag != M + "row":
                continue
            cells = {}
            for c in row.iter(M + "c"):
                v = c.find(M + "v")
                if v is not None:
                    cells[re.match("[A-Z]+", c.get("r")).group()] = strings[int(v.text)] if c.get("t") == "s" else v.text
            row.clear()
            yield cells


def main():
    editions = [d["uri"] for d in json.loads(get(f"{ONS}{DATASET}/data"))["datasets"]]
    newest = max(editions, key=lambda e: e[-4:])
    name = json.loads(get(f"{ONS}{newest}/data"))["downloads"][0]["file"]
    book = zipfile.ZipFile(io.BytesIO(get(f"{ONS}/file?uri={urllib.parse.quote(newest)}/{name}")))
    columns, out = None, []
    for cells in rows(book, "1"):
        if columns is None:
            if cells.get("A") == "Period":
                columns = {text: col for col, text in cells.items()}
            continue
        r = {text: cells.get(col, "") for text, col in columns.items()}
        if re.match("E09|E12|E92|W92|S92|K0", r["Area code"]) and r["Age group"] in AGES:
            out.append([r["Area code"], r["Area name"].strip(), r["Sex"], AGES[r["Age group"]], r["Period"].replace(" to ", "-"),
                        *(round(float(r[k]), 2) for k in ("Life expectancy", "Lower confidence interval", "Upper confidence interval"))])
    out.sort()
    keys = {tuple(r[:5]) for r in out}
    periods = {r[4] for r in out}
    boroughs = {r[0] for r in out if r[0].startswith("E09")}
    assert len(boroughs) == 32, sorted(boroughs)
    assert len(keys) == len(out) and len(out) % (len(periods) * 4) == 0, (len(out), len(periods))
    assert all(10 < r[5] < 95 and r[6] <= r[5] <= r[7] for r in out)
    with OUT.open("w", newline="") as f:
        writer = csv.writer(f, lineterminator="\n")
        writer.writerow(["Area code", "Area", "Sex", "Age", "Period", "Life expectancy", "Lower 95% limit", "Upper 95% limit"])
        writer.writerows(out)
    print(f"{len(out)} rows, {len({r[0] for r in out})} areas, {min(periods)} to {max(periods)}, from {newest}")


if __name__ == "__main__":
    main()
