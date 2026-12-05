"""E6. Dados maiores que a memória: 2 GB para cada motor, spill para disco, e quem não termina."""
import time

from .. import consultas, variantes
from ..util import Results
from .comum import prepara


def run(a):
    res = Results("e06")
    sf = a.sf or 10
    qs = consultas.arquivo("extra/e06.sql")
    for v in variantes.lista(a.variantes) or ["df-2g", "spark-2g", "comet-2g"]:
        ag = prepara(v)
        for nome, q in qs.items():
            print(f"  [{time.strftime('%T')}] {v} {nome}...", flush=True)
            # uma execução só (são pesadas), no modo analyze: o DataFusion informa os bytes despejados no
            # EXPLAIN ANALYZE e o Spark, nas métricas das stages
            r = ag.sql(q[ag.motor], sf=sf, modo="analyze")
            if "erro" in r:
                res.add(v, nome, terminou=False, erro=r["erro"][:150], rss_pico_gb=r.get("rss_pico_gb", float("nan")))
                print(f"    ERRO: {r['erro'][:150]}")
                if r.get("motor_caiu"):
                    ag.usa(v)
                continue
            res.add(v, nome, terminou=True, exec_ms=r["exec_ms"], spill_gb=(r.get("spill_bytes") or 0) / 2**30,
                    rss_pico_gb=r.get("rss_pico_gb", float("nan")), gc_ms=r.get("gc_ms", float("nan")))
    res.table(["terminou", "exec_ms", "spill_gb", "rss_pico_gb", "gc_ms", "erro"], cab=("variante", "consulta"))
    for v in ("df", "spark"):  # devolve as máquinas à configuração de fábrica
        prepara(v, verbose=False)
    return res
