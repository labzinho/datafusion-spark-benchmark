"""E2. Varredura e filtro: Q6 e Q1, filtro aplicado na leitura (pushdown) e dado ordenado × desordenado."""
import time

from .. import consultas, variantes
from ..motores import ambos
from ..util import Results
from .comum import mede, prepara


def _prepara_tabelas(sf):
    for nome in ("lineitem_desord", "lineitem_ord"):
        print(f"  [{time.strftime('%T')}] preparando {nome} nas duas máquinas (só na primeira vez)...", flush=True)
        hs = [ag.preparar(nome, sf) for ag in ambos()]
        igual = hs[0]["sha256"] == hs[1]["sha256"]
        print(f"    {nome}: {hs[0]['bytes'] / 1e6:.0f} MB, sha256 {'IGUAL' if igual else 'DIFERENTE'} nas duas máquinas")


def run(a):
    res = Results("e02")
    sf = a.sf or 10
    _prepara_tabelas(sf)
    q6, q1 = consultas.tpch(6), consultas.tpch(1)
    casos = [("q6", q6), ("q1", q1), ("q6 desordenado", q6.replace("lineitem", "lineitem_desord")),
             ("q6 ordenado", q6.replace("lineitem", "lineitem_ord"))]
    for v in variantes.lista(a.variantes) or ["df", "df-ajustado", "spark", "comet"]:
        ag = prepara(v)
        for nome, q in casos:
            m = mede(ag, q, sf=sf, reps=a.reps, warmup=a.warmup, rotulo=f"{v} {nome}")
            if "erro" in m:
                res.add(v, nome, erro=m["erro"][:120])
                continue
            res.add(v, nome, exec_ms=m["exec_ms"], cpu_pct=m.get("cpu_pct", float("nan")),
                    mb_lidos=m.get("bytes_lidos", 0) / 1e6, rss_pico_gb=m.get("rss_pico_gb", float("nan")))
    res.table(["exec_ms", "cpu_pct", "mb_lidos", "rss_pico_gb", "erro"], cab=("variante", "consulta"))
    return res
