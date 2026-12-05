"""E11 (demonstração). Falha no meio da consulta: o Spark reexecuta as tarefas perdidas; o DataFusion perde a consulta."""
import threading
import time

from .. import consultas
from ..motores import Agente
from ..util import Results
from .comum import prepara


def _com_falha(ag, q, sf, alvo, apos):
    out = {}
    t = threading.Thread(target=lambda: out.update(ag.sql(q, sf=sf)))
    t0 = time.time()
    t.start()
    time.sleep(apos)
    try:
        m = ag.matar(alvo)
        print(f"  [{time.strftime('%T')}] matei {m['morto']} aos {time.time() - t0:.1f} s", flush=True)
    except Exception as e:
        print(f"  (não deu para matar: {e})")
    t.join()
    return out


def _quando(a, base):
    """Mata no meio: --matar-apos segundos, ou 40 % do tempo sem falha (o que vier antes)."""
    return min(a.matar_apos, 0.4 * base.get("exec_ms", 5000) / 1000)


def run(a):
    res = Results("e11")
    sf = a.sf or 10
    n = (consultas.lista(a.consultas) if a.consultas else [9])[0]

    sp = Agente("spark")
    print(f"  [{time.strftime('%T')}] spark: subindo um Spark standalone com 2 workers nesta máquina...", flush=True)
    print("   ", sp.cluster(2)["cluster"])
    ag = prepara("spark-cluster")
    q = consultas.tpch(n, "spark")
    ag.sql(q, sf=sf)  # aquecimento (JVM e executores)
    base = ag.sql(q, sf=sf)
    print(f"  [{time.strftime('%T')}] spark-cluster sem falha: {base.get('exec_ms', 0):.0f} ms", flush=True)
    r = _com_falha(ag, q, sf, "executor", _quando(a, base))
    res.add("spark-cluster", f"q{n} sem falha", terminou="erro" not in base, exec_ms=base.get("exec_ms", float("nan")))
    res.add("spark-cluster", f"q{n} com 1 executor morto", terminou="erro" not in r,
            exec_ms=r.get("exec_ms", float("nan")), erro=r.get("erro", "")[:120])
    sp.cluster(0)
    prepara("spark", verbose=False)

    ag = prepara("df")
    q = consultas.tpch(n)
    ag.sql(q, sf=sf)
    base = ag.sql(q, sf=sf)
    print(f"  [{time.strftime('%T')}] df sem falha: {base.get('exec_ms', 0):.0f} ms", flush=True)
    r = _com_falha(ag, q, sf, "motor", _quando(a, base))
    res.add("df", f"q{n} sem falha", terminou="erro" not in base, exec_ms=base.get("exec_ms", float("nan")))
    res.add("df", f"q{n} com o processo morto", terminou="erro" not in r, exec_ms=r.get("exec_ms", float("nan")),
            erro=r.get("erro", "")[:120])
    prepara("df", verbose=False)
    res.table(["terminou", "exec_ms", "erro"], cab=("variante", "cenário"))
    return res
