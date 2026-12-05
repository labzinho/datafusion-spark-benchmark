"""Pedaços comuns: rodar uma consulta N vezes numa variante e resumir as métricas."""
import statistics
import time

from ..motores import de
from ..util import NodeSampler

METRICAS = ("exec_ms", "e2e_ms", "cpu_s", "rss_pico_gb", "heap_gb", "gc_ms", "bytes_lidos", "spill_bytes")


def mede(ag, q, sf=1, reps=3, warmup=1, fonte="parquet", maquina=False, rotulo=""):
    """warmup + reps execuções no modo `medir`. Devolve a mediana de cada métrica (ou o erro)."""
    for _ in range(warmup):
        r = ag.sql(q, sf=sf, fonte=fonte)
        if "erro" in r:
            return {"erro": r["erro"], "motor_caiu": r.get("motor_caiu", False)}
    runs = []
    smp = NodeSampler(ag.node) if maquina else None
    if smp:
        smp.__enter__()
    try:
        for _ in range(reps):
            r = ag.sql(q, sf=sf, fonte=fonte)
            if "erro" in r:
                return {"erro": r["erro"], "motor_caiu": r.get("motor_caiu", False)}
            runs.append(r)
    finally:
        if smp:
            smp.__exit__()
    out = {}
    for m in METRICAS + ("comet_ops", "jvm_ops", "linhas"):
        vals = [r[m] for r in runs if r.get(m) is not None]
        if vals:
            out[m] = statistics.median(vals) if m not in ("rss_pico_gb", "heap_gb") else max(vals)
    if out.get("exec_ms") and out.get("cpu_s") is not None:
        nucleos = ag.status().get("cpus", 2)
        # quantos núcleos, em média, o processo usou durante a consulta (100 % = todos)
        out["cpu_pct"] = 100 * out["cpu_s"] / (out["exec_ms"] / 1000) / nucleos
    if smp:
        out.update(smp.summary())
    out["reps"] = len(runs)
    if rotulo:
        print(f"  [{time.strftime('%T')}] {rotulo}: {out['exec_ms']:.0f} ms", flush=True)
    return out


def prepara(variante, verbose=True):
    ag = de(variante)
    ag.usa(variante, verbose)
    return ag
