"""E4. Joins e otimizador: Q3, Q5, Q9, Q18 e um join com estimativa errada (onde o AQE do Spark pode vencer)."""
from .. import consultas, variantes
from ..util import Results
from .comum import mede, prepara


def run(a):
    res = Results("e04")
    sf = a.sf or 10
    casos = {f"q{n}": {"datafusion": consultas.tpch(n), "spark": consultas.tpch(n, "spark")}
             for n in (consultas.lista(a.consultas) if a.consultas else [3, 5, 9, 18])}
    casos.update(consultas.arquivo("extra/e04.sql"))
    for v in variantes.lista(a.variantes) or ["df", "spark", "spark-sem-aqe", "comet"]:
        ag = prepara(v)
        for nome, q in casos.items():
            m = mede(ag, q[ag.motor], sf=sf, reps=a.reps, warmup=a.warmup, rotulo=f"{v} {nome}")
            if "erro" in m:
                res.add(v, nome, erro=m["erro"][:120])
                continue
            res.add(v, nome, exec_ms=m["exec_ms"], cpu_pct=m.get("cpu_pct", float("nan")),
                    rss_pico_gb=m.get("rss_pico_gb", float("nan")))
    res.table(["exec_ms", "cpu_pct", "rss_pico_gb", "erro"], cab=("variante", "consulta"))
    return res
