"""X5. Cache frio × quente: a mesma consulta logo depois de esvaziar o cache de páginas e depois, com ele cheio."""
import time

from .. import consultas, variantes
from ..util import Results
from .comum import prepara


def run(a):
    res = Results("x5")
    sf = a.sf or 10
    for v in variantes.lista(a.variantes) or ["df", "spark"]:
        ag = prepara(v)
        for n in consultas.lista(a.consultas) if a.consultas else [1, 6]:
            q = consultas.tpch(n, ag.motor)
            ag.sql(q, sf=sf)  # a sessão já conhece os arquivos (metadados em cache no motor)
            ag.drop_caches()
            frio = ag.sql(q, sf=sf)
            quente = ag.sql(q, sf=sf)
            print(f"  [{time.strftime('%T')}] {v} q{n:02d}: frio {frio['exec_ms']:.0f} ms, quente {quente['exec_ms']:.0f} ms", flush=True)
            res.add(v, f"q{n:02d}", frio_ms=frio["exec_ms"], quente_ms=quente["exec_ms"],
                    frio_sobre_quente=frio["exec_ms"] / quente["exec_ms"])
    res.table(["frio_ms", "quente_ms", "frio_sobre_quente"], cab=("variante", "consulta"))
    return res
