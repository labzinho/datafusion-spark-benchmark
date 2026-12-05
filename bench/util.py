"""Percentis, média geométrica, coleta do node_exporter e gravação de resultados."""
import csv
import math
import re
import threading
import time
from datetime import datetime, timezone

import httpx
import numpy as np

from . import config


def pct(values, ps=(50, 95, 99)) -> dict:
    if len(values) == 0:
        return {f"p{p}": float("nan") for p in ps}
    a = np.asarray(values, dtype=float)
    return {f"p{p}": float(np.percentile(a, p)) for p in ps}


def media_geo(values):
    v = [x for x in values if x and x == x and x > 0]
    return math.exp(sum(math.log(x) for x in v) / len(v)) if v else float("nan")


def now():
    return time.perf_counter()


# ---------------------------------------------------------------- node_exporter

_CPU = re.compile(r'^node_cpu_seconds_total\{cpu="(\d+)",mode="(\w+)"\} ([0-9.e+]+)$', re.M)
_MEM = re.compile(r'^node_memory_(MemTotal|MemAvailable)_bytes ([0-9.e+]+)$', re.M)


def _scrape(url):
    t = httpx.get(url, timeout=5).text
    busy = idle = 0.0
    for _, mode, v in _CPU.findall(t):
        if mode in ("idle", "iowait"):
            idle += float(v)
        else:
            busy += float(v)
    mem = {k: float(v) for k, v in _MEM.findall(t)}
    return busy, idle, mem.get("MemTotal", 0) - mem.get("MemAvailable", 0)


class NodeSampler:
    """Amostra CPU (%) e memória usada (GiB) da MÁQUINA do motor a cada `every` s."""

    def __init__(self, url, every=1.0):
        self.url, self.every = url, every
        self.cpu, self.mem = [], []
        self._stop = threading.Event()
        self._t = None

    def __enter__(self):
        if not self.url:
            return self
        try:
            _scrape(self.url)
        except Exception as e:
            print(f"  (node_exporter indisponível em {self.url}: {e})")
            self.url = None
            return self
        self._t = threading.Thread(target=self._run, daemon=True)
        self._t.start()
        return self

    def _run(self):
        prev = _scrape(self.url)
        while not self._stop.wait(self.every):
            try:
                cur = _scrape(self.url)
            except Exception:
                continue
            db, di = cur[0] - prev[0], cur[1] - prev[1]
            if db + di > 0:
                self.cpu.append(100 * db / (db + di))
            self.mem.append(cur[2] / 2**30)
            prev = cur

    def __exit__(self, *a):
        self._stop.set()
        if self._t:
            self._t.join()

    def summary(self) -> dict:
        if not self.cpu:
            return {}
        return {"cpu_maquina_pct": float(np.mean(self.cpu)), "mem_maquina_gib": float(np.max(self.mem))}


# ---------------------------------------------------------------- resultados

class Results:
    """Formato longo: experimento, motor, rótulo (variante/consulta), métrica, valor."""

    def __init__(self, exp):
        self.exp = exp
        self.rows = []
        self.stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    def add(self, motor, rotulo, **metrics):
        for k, v in metrics.items():
            self.rows.append({"experimento": self.exp, "motor": motor, "rotulo": rotulo, "metrica": k, "valor": v})

    def save(self):
        config.RESULTS.mkdir(parents=True, exist_ok=True)
        p = config.RESULTS / f"{self.exp}-{self.stamp}.csv"
        with open(p, "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=["experimento", "motor", "rotulo", "metrica", "valor"])
            w.writeheader()
            w.writerows(self.rows)
        return p

    def table(self, metrics=None, rows=None, cab=("motor", "rótulo")):
        """Imprime (motor, rótulo) nas linhas e as métricas nas colunas."""
        keys, order = {}, []
        for r in rows or self.rows:
            k = (r["motor"], r["rotulo"])
            if k not in keys:
                keys[k] = {}
                order.append(k)
            keys[k][r["metrica"]] = r["valor"]
        metrics = metrics or list(dict.fromkeys(r["metrica"] for r in rows or self.rows))
        tabela([list(cab) + metrics] + [[k[0], k[1]] + [keys[k].get(m, "") for m in metrics] for k in order])


def tabela(linhas):
    """Imprime uma tabela alinhada; a primeira linha é o cabeçalho."""
    linhas = [[_fmt(c) for c in l] for l in linhas]
    widths = [max(len(str(l[i])) for l in linhas) for i in range(len(linhas[0]))]
    for i, l in enumerate(linhas):
        print("  " + "  ".join(str(c).rjust(w) if j > 0 and _num(c) else str(c).ljust(w)
                               for j, (c, w) in enumerate(zip(l, widths))).rstrip())
        if i == 0:
            print("  " + "  ".join("-" * w for w in widths))


def _num(c):
    return bool(re.fullmatch(r"[-0-9 .—×x]+", str(c)))


def _fmt(v):
    if isinstance(v, bool):
        return "sim" if v else "não"
    if isinstance(v, float):
        if v != v:
            return "—"
        if v == int(v) and abs(v) < 1e15:
            return f"{int(v):,}".replace(",", " ")
        if abs(v) >= 1000:
            return f"{v:,.0f}".replace(",", " ")
        return f"{v:.1f}" if abs(v) >= 100 else (f"{v:.2f}" if abs(v) >= 1 else f"{v:.3f}")
    if isinstance(v, int) and abs(v) >= 10000:
        return f"{v:,}".replace(",", " ")
    return v
