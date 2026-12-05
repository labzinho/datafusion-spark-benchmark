"""E5. TPC-H completo: 22 consultas × 5 variantes, média geométrica e razão consulta a consulta.

No laboratório na AWS esta rodada é feita em segundo plano logo depois do boot (leva cerca de 1 h).
`bench run e05 --relatorio` só relê o resultado mais recente, sem medir de novo.
"""
import csv
import time

from .. import check, config, consultas, variantes
from ..util import Results, media_geo, tabela
from .comum import mede, prepara


def run(a):
    sf = a.sf or 10
    if a.relatorio:
        return relatorio(sf)
    res = Results("e05")
    nomes = variantes.lista(a.variantes) or variantes.PRINCIPAIS
    qs = consultas.lista(a.consultas)
    for v in nomes:
        res.save()  # grava a cada variante: uma rodada interrompida não perde o que já mediu
        ag = prepara(v)
        for n in qs:
            q = consultas.tpch(n, ag.motor)
            m = mede(ag, q, sf=sf, reps=a.reps, warmup=a.warmup)
            if "erro" in m:
                print(f"  [{time.strftime('%T')}] {v:<15} q{n:02d}: ERRO {m['erro'][:100]}", flush=True)
                res.add(v, f"q{n:02d}", erro=m["erro"][:200], sf=sf)
                if m.get("motor_caiu"):
                    ag.usa(v)
                continue
            print(f"  [{time.strftime('%T')}] {v:<15} q{n:02d}: {m['exec_ms']:8.0f} ms", flush=True)
            res.add(v, f"q{n:02d}", sf=sf, **{k: m[k] for k in ("exec_ms", "e2e_ms", "cpu_pct", "rss_pico_gb", "gc_ms",
                                                                "bytes_lidos", "comet_ops", "jvm_ops") if k in m})
    _imprime(res.rows, sf)
    return res


def relatorio(sf):
    """Junta as rodadas do E5: para cada variante, vale a rodada MAIS RECENTE que a mediu."""
    arqs = sorted(config.RESULTS.glob("e05-2*.csv"))
    if not arqs:
        raise SystemExit("nenhum resultado do E5 ainda (a rodada do boot terminou? veja /var/log/bench-e05.log no hub)")
    por_variante = {}
    for arq in arqs:
        with open(arq) as f:
            rows = list(csv.DictReader(f))
        for v in dict.fromkeys(r["motor"] for r in rows):
            por_variante[v] = (arq.name, [r for r in rows if r["motor"] == v])
    rows = []
    for v in [x for x in variantes.PRINCIPAIS if x in por_variante] + [x for x in por_variante if x not in variantes.PRINCIPAIS]:
        print(f"  {v}: {por_variante[v][0]}")
        rows += por_variante[v][1]
    for r in rows:
        try:
            r["valor"] = float(r["valor"])
        except ValueError:
            pass
    res = Results("e05-relatorio")
    res.rows = rows
    _imprime(rows, sf)
    return res


def _imprime(rows, sf):
    t, comet = {}, {}
    for r in rows:
        if r["metrica"] == "exec_ms":
            t.setdefault(r["rotulo"], {})[r["motor"]] = r["valor"]
        if r["metrica"] in ("comet_ops", "jvm_ops"):
            comet.setdefault(r["rotulo"], {})[r["metrica"]] = r["valor"]
    nomes = list(dict.fromkeys(r["motor"] for r in rows))
    fora = check.divergentes(sf) | check.divergentes(1)
    ref = "spark" if "spark" in nomes else nomes[0]
    linhas = [["consulta"] + [f"{v} ms" for v in nomes] + [f"spark ÷ {v}" for v in nomes if v != ref] + ["comet nativos"]]
    for q in sorted(t):
        l = [q + (" *" if q in fora else "")] + [t[q].get(v, float("nan")) for v in nomes]
        l += [t[q].get(ref, float("nan")) / t[q][v] if t[q].get(v) else float("nan") for v in nomes if v != ref]
        c = comet.get(q)
        l.append(f"{c['comet_ops']:.0f}/{c['comet_ops'] + c['jvm_ops']:.0f}" if c else "")
        linhas.append(l)
    validas = [q for q in t if q not in fora and all(t[q].get(v) for v in nomes)]
    mg = {v: media_geo([t[q][v] for q in validas]) for v in nomes}
    linhas.append(["média geo."] + [mg[v] for v in nomes] + [mg[ref] / mg[v] for v in nomes if v != ref] + [""])
    tabela(linhas)
    print(f"\n  média geométrica sobre {len(validas)} consultas válidas em todas as variantes"
          + (f" (* = divergente no bench check, fora da média)" if fora else ""))
