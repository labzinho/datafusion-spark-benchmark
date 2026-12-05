"""E9. UDF em Python: função nativa × UDF linha a linha × UDF vetorizada (Arrow), nos dois motores."""
from .. import consultas, variantes
from ..util import Results
from .comum import mede, prepara


def run(a):
    res = Results("e09")
    sf = a.sf or 1
    qs = consultas.arquivo("extra/e09.sql")
    for v in variantes.lista(a.variantes) or ["df", "spark", "comet"]:
        ag = prepara(v)
        base = None
        for nome, q in qs.items():
            m = mede(ag, q[ag.motor], sf=sf, reps=a.reps, warmup=a.warmup, rotulo=f"{v} {nome}")
            if "erro" in m:
                res.add(v, nome, erro=m["erro"][:150])
                continue
            base = base or m["exec_ms"]
            res.add(v, nome, exec_ms=m["exec_ms"], vezes_a_nativa=m["exec_ms"] / base,
                    cpu_pct=m.get("cpu_pct", float("nan")), rss_pico_gb=m.get("rss_pico_gb", float("nan")))
    res.table(["exec_ms", "vezes_a_nativa", "cpu_pct", "rss_pico_gb", "erro"], cab=("variante", "função"))
    return res
