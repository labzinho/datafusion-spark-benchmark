"""E10. Mesma SQL, mesma resposta? Casos de borda nos dois motores (e no Comet)."""
from .. import check, consultas, variantes
from ..util import Results, tabela
from .comum import prepara


def _valor(r):
    if "erro" in r:
        return "ERRO: " + r["erro"].split("\n")[0][:60]
    if not r["dados"]:
        return "(vazio)"
    return ", ".join(str(x) for x in r["dados"][0])


def run(a):
    res = Results("e10")
    qs = consultas.arquivo("extra/e10.sql")
    nomes = variantes.lista(a.variantes) or ["df", "spark", "comet"]
    out = {}
    for v in nomes:
        ag = prepara(v)
        for nome, q in qs.items():
            r = ag.sql(q[ag.motor], sf=1, modo="resultado")
            out[(v, nome)] = _valor(r)
            res.add(v, nome, resposta=out[(v, nome)])
    linhas = [["caso"] + nomes + ["iguais?"]]
    for nome in qs:
        vals = [out[(v, nome)] for v in nomes]
        linhas.append([nome] + vals + ["sim" if len(set(vals)) == 1 else "NÃO"])
    tabela(linhas)
    div = check.divergentes(a.sf or 1)
    print(f"\n  bench check SF{a.sf or 1}: " + (f"consultas divergentes: {', '.join(sorted(div))}" if div
                                                 else "nenhuma consulta do TPC-H divergiu"))
    return res
