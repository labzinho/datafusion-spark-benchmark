"""E3. Agregação: 4 grupos × milhões de grupos (tabela hash, shuffle e o número de partições)."""
from .. import consultas, variantes
from ..util import Results
from .comum import mede, prepara


def run(a):
    res = Results("e03")
    sf = a.sf or 10
    qs = consultas.arquivo("extra/e03.sql")
    for v in variantes.lista(a.variantes) or ["df", "spark", "spark-ajustado", "comet"]:
        ag = prepara(v)
        for nome, q in qs.items():
            m = mede(ag, q[ag.motor], sf=sf, reps=a.reps, warmup=a.warmup, rotulo=f"{v} {nome}")
            if "erro" in m:
                res.add(v, nome, erro=m["erro"][:120])
                continue
            res.add(v, nome, exec_ms=m["exec_ms"], cpu_pct=m.get("cpu_pct", float("nan")),
                    rss_pico_gb=m.get("rss_pico_gb", float("nan")), gc_ms=m.get("gc_ms", float("nan")))
    res.table(["exec_ms", "cpu_pct", "rss_pico_gb", "gc_ms", "erro"], cab=("variante", "consulta"))
    return res
