#!/usr/bin/env python3
"""
weatherJmaRawHtmlData/*.html(fetch_weather_jma_raw.py の生HTML)を、data/weather_daily_jma_v2.json にまとめる(段階2)。
旧 data/weather_daily.json は残す(旧パーサは '--' と ')'/']' 付きの値を None にしていた)。

出力: {"<venue>_<YYYYMMDD>": {temp_mean,temp_max,temp_min,humidity,wind_speed,precip, precip_kind, nflag}}
  precip       : 日降水量mm。'--'(降水なし)は 0.0。'0.0'(0.5mm未満の降水)も 0.0。
  precip_kind  : 0=降水なし('--')  1=0.5mm未満('0.0')  2=0.5mm以上  None=欠測('×','///',空)
  nflag        : 6要素のうち、品質フラグ付き(')' 準正常 / ']' 資料不足 / '#' 品質に問題 / '*')の個数。値は数値として残す
  それ以外の欠測は None。
JMA表示の記号: '--'=現象なし(降水)、'×'=欠測、'///'=その要素を観測していない、')'=準正常値、']'=資料不足値。
使い方: .venv/bin/python3 functions/scrape/parse_weather_jma.py   (件数と None の内訳を表示)
"""
import glob, json, os, re, sys, collections

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.abspath(os.path.join(HERE, "..", ".."))
sys.path.insert(0, HERE)
from fetch_weather_jma_raw import STATION

IDX = {"precip": 3, "temp_mean": 6, "temp_max": 7, "temp_min": 8, "humidity": 9, "wind_speed": 11}
NUM = re.compile(r"^-?\d+(\.\d+)?$")


def clean(s):
    s = re.sub(r"<[^>]+>", "", s)
    return s.replace("&nbsp;", " ").replace("\n", "").replace("\r", "").strip()


def cell(s):
    """-> (kind, value, flagged)  kind: 'val' | 'none'('--') | 'missing'"""
    s = s.strip()
    if s == "--":
        return "none", None, False
    if s in ("", "×", "///", "#"):
        return "missing", None, False
    m = re.match(r"^(-?\d+(?:\.\d+)?)\s*([)\]#*]*)$", s)
    if m:
        return "val", float(m.group(1)), bool(m.group(2))
    return "missing", None, False


def parse_file(path):
    h = open(path, encoding="utf-8", errors="ignore").read()
    out = {}
    for row in re.findall(r"<tr[^>]*>(.*?)</tr>", h, re.S):
        c = [clean(x) for x in re.findall(r"<td[^>]*>(.*?)</td>", row, re.S)]
        if len(c) < 12 or not c[0].isdigit():
            continue
        day = int(c[0])
        if not 1 <= day <= 31:
            continue
        rec, nflag = {}, 0
        for name, i in IDX.items():
            kind, v, fl = cell(c[i])
            nflag += fl
            if name == "precip":
                if kind == "none":
                    rec["precip"], rec["precip_kind"] = 0.0, 0
                elif kind == "val":
                    rec["precip"], rec["precip_kind"] = v, (1 if v == 0.0 else 2)
                else:
                    rec["precip"], rec["precip_kind"] = None, None
            else:
                rec[name] = v
        rec["nflag"] = nflag
        out[day] = rec
    return out


def main():
    mon = {}
    for f in sorted(glob.glob(os.path.join(HERE, "weatherJmaRawHtmlData", "*.html"))):
        prec, block, ym = os.path.basename(f)[:-5].split("_")
        mon[(int(prec), int(block), ym)] = parse_file(f)
    print("観測所×月", len(mon))
    out, stat = {}, collections.Counter()
    for v, (prec, block) in STATION.items():
        for (p, b, ym), days in mon.items():
            if (p, b) != (prec, block):
                continue
            for d, rec in days.items():
                out[f"{v}_{ym}{d:02d}"] = rec
    for r in out.values():
        stat["n"] += 1
        stat["precip_none('--')"] += r["precip_kind"] == 0
        stat["precip_trace"] += r["precip_kind"] == 1
        stat["precip_ge0.5"] += r["precip_kind"] == 2
        stat["precip_missing"] += r["precip_kind"] is None
        for k in ("temp_mean", "temp_max", "temp_min", "humidity", "wind_speed"):
            stat[k + "_missing"] += r[k] is None
        stat["any_flag"] += r["nflag"] > 0
    print(json.dumps(stat, ensure_ascii=False, indent=1))
    p = os.path.join(ROOT, "data", "weather_daily_jma_v2.json")
    json.dump(out, open(p, "w"), separators=(",", ":"))
    print("保存", p, len(out))


if __name__ == "__main__":
    main()
