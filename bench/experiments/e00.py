"""E0. O harness é gargalo? SELECT 1, count(*) só com metadados e o custo do caminho hub → agente → motor."""
from .. import variantes
from ..util import Results
from .comum import mede, prepara

CONSULTAS = {
    "select_1": "SELECT 1",
    "count_lineitem": "SELECT count(*) FROM lineitem",
}


def run(a):
    res = Results("e00")
    for v in variantes.lista(a.variantes) or ["df", "spark"]:
        ag = prepara(v)
        for nome, q in CONSULTAS.items():
            m = mede(ag, q, sf=a.sf or 1, reps=max(a.reps, 20), warmup=max(a.warmup, 3))
            if "erro" in m:
                res.add(v, nome, erro=m["erro"])
                continue
            res.add(v, nome, exec_ms=m["exec_ms"], e2e_ms=m["e2e_ms"], harness_ms=m["e2e_ms"] - m["exec_ms"],
                    bytes_lidos=m.get("bytes_lidos", 0))
    res.table(["exec_ms", "e2e_ms", "harness_ms", "bytes_lidos"], cab=("variante", "consulta"))
    return res
