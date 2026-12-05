"""X3. Rust puro × bindings Python: datafusion-cli × datafusion-python, com as mesmas consultas e a mesma versão."""
import time

from .. import consultas
from ..motores import Agente
from ..util import Results


def run(a):
    res = Results("x3")
    sf = a.sf or 10
    ag = Agente("datafusion")
    for n in consultas.lista(a.consultas) if a.consultas else [1, 3, 6, 9, 18]:
        q = consultas.tpch(n)
        for prog in ("datafusion-cli", "datafusion-python"):
            r = ag.frio(prog, q, sf=sf, reps=a.reps + 1)
            c = r["consultas_ms"][1:]  # a 1ª execução de cada processo fica de fora
            print(f"  [{time.strftime('%T')}] q{n:02d} {prog}: {min(c):.0f} ms", flush=True)
            res.add(prog, f"q{n:02d}", melhor_ms=min(c), pior_ms=max(c))
    res.table(["melhor_ms", "pior_ms"], cab=("programa", "consulta"))
    return res
