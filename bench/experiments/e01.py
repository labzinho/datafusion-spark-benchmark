"""E1. Partida a frio: um processo NOVO para cada medição (Rust puro, Python + Rust, Python + JVM)."""
import time

from .. import consultas
from ..motores import Agente
from ..util import Results

PROGRAMAS = [("datafusion", "datafusion-cli"), ("datafusion", "datafusion-python"),
             ("spark", "pyspark"), ("spark", "spark-submit")]


def run(a):
    res = Results("e01")
    sf = a.sf or 1
    n = consultas.lista(a.consultas)[0] if a.consultas else 6  # padrão: Q6
    reps = 5
    for motor, prog in PROGRAMAS:
        ag = Agente(motor)
        q = consultas.tpch(n, motor)
        for i in range(a.reps):
            print(f"  [{time.strftime('%T')}] {prog}: processo novo #{i + 1} (Q{n}, SF{sf}, {reps} execuções)", flush=True)
            try:
                r = ag.frio(prog, q, sf=sf, reps=reps)
            except Exception as e:
                res.add(motor, prog, erro=str(e)[:200])
                break
            c = r.get("consultas_ms") or [float("nan")]
            res.add(motor, f"{prog} #{i + 1}", total_ms=r["total_ms"], partida_ms=r.get("partida_ms", float("nan")),
                    consulta_1_ms=c[0], consulta_5_ms=c[-1], primeira_sobre_ultima=c[0] / c[-1] if c[-1] else float("nan"))
    res.table(["total_ms", "partida_ms", "consulta_1_ms", "consulta_5_ms", "primeira_sobre_ultima"],
              cab=("motor", "programa"))
    return res
