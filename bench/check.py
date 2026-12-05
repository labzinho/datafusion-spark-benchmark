"""bench check: as respostas dos motores são as mesmas? (portão de corretude)

Cada consulta roda em cada variante no modo `resultado`; as linhas são ordenadas e os números
comparados com tolerância de 0,01 (decimais × ponto flutuante). Consulta divergente NÃO entra
nas comparações de tempo: vira assunto do E10.
"""
import json
import time

from . import config, consultas, variantes
from .motores import de
from .util import Results, tabela


def _norm(v):
    if isinstance(v, bool) or v is None:
        return v
    if isinstance(v, (int, float)):
        return float(v)
    return str(v).rstrip()


def _chave(linha):
    return tuple((0, round(x, 1)) if isinstance(x, float) else (1, str(x)) for x in linha)


def iguais(a, b):
    """a, b: listas de linhas. Devolve (bool, motivo)."""
    if len(a) != len(b):
        return False, f"{len(a)} × {len(b)} linhas"
    A = sorted(([_norm(v) for v in l] for l in a), key=_chave)
    B = sorted(([_norm(v) for v in l] for l in b), key=_chave)
    for i, (la, lb) in enumerate(zip(A, B)):
        if len(la) != len(lb):
            return False, f"{len(la)} × {len(lb)} colunas"
        for x, y in zip(la, lb):
            if isinstance(x, float) and isinstance(y, float):
                if abs(x - y) > 0.01 + 1e-9 * abs(x):
                    return False, f"linha {i}: {x} × {y}"
            elif x != y:
                return False, f"linha {i}: {x!r} × {y!r}"
    return True, ""


def run(sf, nomes, qs):
    res = Results("check")
    respostas = {}
    for v in nomes:
        ag = de(v)
        ag.usa(v)
        for n in qs:
            r = ag.sql(consultas.tpch(n, ag.motor), sf=sf, modo="resultado", limite=100_000)
            respostas[(v, n)] = r
            print(f"  [{time.strftime('%T')}] {v:<15} q{n:02d}: " +
                  (f"ERRO {r['erro'][:100]}" if "erro" in r else f"{r['linhas']} linhas em {r['exec_ms']:.0f} ms"),
                  flush=True)
    ref = nomes[0]
    linhas = [["consulta", "linhas"] + nomes + ["override spark"]]
    divergentes = {}
    for n in qs:
        base = respostas[(ref, n)]
        lin = [f"q{n:02d}", base.get("linhas", "—")]
        for v in nomes:
            r = respostas[(v, n)]
            if "erro" in r:
                st = "ERRO"
                divergentes.setdefault(f"q{n:02d}", []).append(f"{v}: {r['erro'][:200]}")
            elif v == ref:
                st = "ref"
            elif "erro" in base:
                st = "—"
            else:
                ok, motivo = iguais(base["dados"], r["dados"])
                st = "ok" if ok else "DIVERGE"
                if not ok:
                    divergentes.setdefault(f"q{n:02d}", []).append(f"{v}: {motivo}")
            res.add(v, f"q{n:02d}", status=st, linhas=r.get("linhas", 0))
            lin.append(st)
        lin.append("sim" if consultas.tem_override(n) else "")
        linhas.append(lin)
    tabela(linhas)
    if divergentes:
        print("\n  divergências (ficam fora das comparações de tempo):")
        for k, v in divergentes.items():
            for m in v:
                print(f"    {k}  {m}")
    else:
        print(f"\n  as {len(qs)} consultas devolvem a mesma resposta em {', '.join(nomes)}")
    config.RESULTS.mkdir(parents=True, exist_ok=True)
    (config.RESULTS / f"check-sf{sf}.json").write_text(json.dumps(divergentes, indent=1, ensure_ascii=False))
    return res


def divergentes(sf):
    p = config.RESULTS / f"check-sf{sf}.json"
    return set(json.loads(p.read_text())) if p.exists() else set()
