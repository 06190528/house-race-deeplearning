"""クローラの発射間隔を、サイトの様子を見ながら自動で調整する(AIMD方式)。
  - 異常がなければ、一定時間ごとに間隔を少しずつ縮める(速くする)。下限(floor)より速くしない
  - 5xx/429の増加、または応答時間の急な悪化(=ブロックの前兆)を見たら、間隔を2倍にして(速度を半分に)、しばらく上げない
  - 403などで本当にブロックされたら(block())、ブロックされた速度(前兆で倍にする前の間隔)の半分より速い設定は使わない(floorを引き上げて保存)
  - 学んだ下限は永久ではない。3時間ごとに15%ずつ緩め、設定の下限まで戻って再挑戦できる(サイトの一時的な不調を永久に引きずらないため)
  - 通信エラー(status 0)は回線の問題なので、サイトの評価には使わない
  状態は <data>/rate.json に保存(間隔と、学んだ下限)。再起動しても引き継ぐ。
使い方: r = AdaptiveRate(path, start=1.5, floor=0.8); 毎回の発射前に r.get()、結果を r.record(status, 秒数)、ブロック時に r.block()
"""
import json
import statistics
import threading
import time
from collections import deque
from datetime import datetime
from pathlib import Path


class AdaptiveRate:
    def __init__(self, path, start, floor, stage_floor=0, stage_after=3600, up_every=600, up_factor=0.92, hold=1800, decay_every=10800, decay_factor=0.85, lat_ratio=2.5, bad_limit=3):
        self.path, self.lock = Path(path), threading.Lock()
        self.start, self.floor = start, floor
        self.final_floor, self.stage_after, self.unlocked = floor, stage_after, False
        self.staged = 0 < floor < stage_floor < start   # 段階的に下げる(まず stage_floor、そこで stage_after 秒問題なければ floor まで)
        if self.staged:
            self.floor = stage_floor
        self.base_floor = self.floor           # 設定上の下限(学んだ下限は含まない)
        self.decay_every, self.decay_factor = decay_every, decay_factor
        self.learned_at = time.time()
        self.pre_warn, self.warn_at = 0.0, 0.0  # 直近の前兆で倍にする前の間隔と、その時刻
        self.at_floor_since = None
        self.ok_since_block = False            # 前回のブロック(起動後はじめて)から、1件でも200が取れたか。取れていなければ、サイト障害の続きとみなして下限を学習しない
        self.up_every, self.up_factor, self.hold, self.lat_ratio, self.bad_limit = up_every, up_factor, hold, lat_ratio, bad_limit
        self.max_interval = start * 3          # これより遅くはしない
        self.learned_floor = 0.0
        self.interval = start
        try:
            s = json.loads(self.path.read_text(encoding="utf-8"))
            self.learned_floor = s.get("learned_floor", 0.0)
            if self.staged and s.get("unlocked"):
                self.unlocked, self.floor, self.base_floor = True, self.final_floor, self.final_floor
            self.learned_at = s.get("learned_at", self.learned_at)
            self._decay_learned()                                       # 停止中の時間ぶん、学んだ下限を緩める
            self.floor = max(self.base_floor, self.learned_floor)   # 設定の下限は保存せず、ブロックで学んだ下限だけ引き継ぐ
            self.max_interval = max(self.max_interval, self.floor)
            self.interval = min(max(s.get("interval", start), self.floor), self.max_interval)
        except Exception:
            pass
        now = time.monotonic()
        self.last_change, self.hold_until, self.last_warn = now, 0.0, 0.0
        self.recent = deque(maxlen=20)         # 直近の「異常か」(5xx/429)
        self.lat = deque(maxlen=20)
        self.base_lat = []                     # 最初の30件の応答時間(基準)
        self._log(f"開始 interval={self.interval:.2f}s floor={self.floor:.2f}s")

    def _log(self, m):
        print(f"[rate {datetime.now():%H:%M:%S}] {m}", flush=True)

    def _decay_learned(self):
        """学んだ下限を、decay_every秒ごとに decay_factor 倍へ緩める。設定の下限以下になれば学習を消す。緩めたらTrue"""
        if self.learned_floor <= 0:
            return False
        n = int((time.time() - self.learned_at) // self.decay_every)
        if n <= 0:
            return False
        self.learned_at += n * self.decay_every
        lf = self.learned_floor * self.decay_factor ** n
        self.learned_floor = 0.0 if lf <= self.base_floor else lf
        self._log(f"学んだ下限を緩める → {self.learned_floor:.2f}s(0は学習なし)")
        return True

    def _save(self):
        try:
            self.path.write_text(json.dumps({"interval": self.interval, "learned_floor": self.learned_floor, "learned_at": self.learned_at, "unlocked": self.unlocked}), encoding="utf-8")
        except Exception:
            pass

    def get(self):
        return self.interval

    def record(self, status, latency):
        if status == 0:
            return
        with self.lock:
            now = time.monotonic()
            self.recent.append(status >= 500 or status == 429)
            if status == 200:
                self.ok_since_block = True
                if len(self.base_lat) < 30:
                    self.base_lat.append(latency)
                else:
                    self.lat.append(latency)
            bad = sum(self.recent)
            slow = (len(self.lat) == 20 and len(self.base_lat) >= 30
                    and statistics.mean(self.lat) > self.lat_ratio * statistics.median(self.base_lat))
            if bad >= self.bad_limit or slow:
                if now - self.last_warn > 60:
                    self.last_warn = now
                    old = self.interval
                    self.pre_warn, self.warn_at = old, now
                    self.interval = min(self.interval * 2, self.max_interval)
                    self.hold_until, self.last_change = now + self.hold, now
                    self.recent.clear(); self.lat.clear(); self.at_floor_since = None
                    self._log(f"前兆(5xx/429 {bad}件, 遅延{'あり' if slow else 'なし'}) interval {old:.2f}->{self.interval:.2f}s、{self.hold//60}分は上げない")
                    self._save()
                return
            if self.staged and not self.unlocked and self.interval <= self.floor and now >= self.hold_until:
                if self.at_floor_since is None:
                    self.at_floor_since = now
                elif now - self.at_floor_since >= self.stage_after:
                    self.unlocked, self.base_floor = True, self.final_floor
                    self.floor = max(self.base_floor, self.learned_floor)
                    self._log(f"下限{self.stage_after//60}分問題なし → 下限を {self.floor:.2f}s に下げる")
                    self._save()
            if self._decay_learned():
                self.floor = max(self.base_floor, self.learned_floor)
                self._save()
            if now >= self.hold_until and now - self.last_change >= self.up_every and self.interval > self.floor:
                old = self.interval
                self.interval = max(self.floor, self.interval * self.up_factor)
                self.last_change = now
                self._log(f"異常なし interval {old:.2f}->{self.interval:.2f}s")
                self._save()

    def block(self):
        """本当にブロックされた。ブロックされた速度の半分より速い設定は、当面使わない。
        直前(10分以内)に前兆で間隔を倍にしていたら、ブロックされた速度は倍にする前の間隔。"""
        with self.lock:
            if not self.ok_since_block:
                self._log("ブロック検知だが、起動後(または前回のブロック後)に200が取れていない=サイト障害の続きとみなし、下限は学習しない")
                return
            self.ok_since_block = False
            blocked_at =self.pre_warn if self.pre_warn and time.monotonic() - self.warn_at < 600 else self.interval
            self.floor = max(self.floor, blocked_at * 2)
            self.learned_floor = self.floor
            self.learned_at = time.time()
            self.at_floor_since = None
            self.max_interval = max(self.max_interval, self.floor)
            self.interval = self.floor
            self._log(f"ブロック検知: floor={self.floor:.2f}s に引き上げ")
            self._save()
