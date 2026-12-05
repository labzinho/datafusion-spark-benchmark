"""bench: harness do laboratório DataFusion × Spark.

  bench ping                                   versão e variante em cada máquina de motor
  bench gen --sf 10                            gera o TPC-H nas duas máquinas e confere os sha256
  bench check --sf 1                           as respostas das 22 consultas batem entre os motores?
  bench run eXX [opções]                       roda um experimento e grava results/eXX-*.csv
  bench sql <variante> "SELECT ..." [--sf 1]   roda uma consulta e imprime o resultado
  bench explain <variante> q03 [--analyze]     plano da consulta (q03 = TPC-H Q3, ou um SELECT)
  bench restart <variante>                     sobe o processo do motor com outra variante
  bench reset                                  volta as duas máquinas para df e spark de fábrica
  bench dropcache                              esvazia o cache de páginas das duas máquinas
  bench variantes                              lista as variantes e o que cada uma muda
"""
import argparse
import importlib
import json
import sys

from . import consultas, variantes
from .motores import Agente, MotorErro, ambos, de
from .util import tabela


def _consulta(texto, motor):
    t = texto.strip()
    if t.lower().startswith("q") and t[1:].isdigit():
        return consultas.tpch(int(t[1:]), motor)
    return t


def main(argv=None):
    ap = argparse.ArgumentParser(prog="bench", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("ping")
    sub.add_parser("variantes")
    g = sub.add_parser("gen")
    g.add_argument("--sf", type=int, default=1)
    g.add_argument("--formato", default="parquet", choices=["parquet", "csv"])
    g.add_argument("--tabelas", default=None)
    c = sub.add_parser("check")
    c.add_argument("--sf", type=int, default=1)
    c.add_argument("--variantes", default="df,spark,comet")
    c.add_argument("--consultas", default="todas")
    q = sub.add_parser("sql")
    q.add_argument("variante")
    q.add_argument("consulta")
    q.add_argument("--sf", type=int, default=1)
    q.add_argument("--limite", type=int, default=50)
    e = sub.add_parser("explain")
    e.add_argument("variante")
    e.add_argument("consulta")
    e.add_argument("--sf", type=int, default=1)
    e.add_argument("--analyze", action="store_true")
    rt = sub.add_parser("restart")
    rt.add_argument("variante")
    sub.add_parser("reset")
    sub.add_parser("dropcache")

    r = sub.add_parser("run")
    r.add_argument("exp")
    r.add_argument("--sf", type=int, default=0, help="fator de escala (padrão: o do experimento)")
    r.add_argument("--variantes", default="", help="ex.: df,spark,comet (padrão: as do experimento)")
    r.add_argument("--consultas", default="", help="ex.: 1,6,18 (padrão: as do experimento)")
    r.add_argument("--reps", type=int, default=3)
    r.add_argument("--warmup", type=int, default=1)
    r.add_argument("--usuarios", default="1,4,16", help="E7: níveis de concorrência")
    r.add_argument("--duracao", type=int, default=30, help="E7: segundos por nível")
    r.add_argument("--matar-apos", type=float, default=60, help="E11: segundos até matar (máx.; padrão: 40 %% do tempo sem falha)")
    r.add_argument("--relatorio", action="store_true", help="E5: só relê o último resultado (a rodada do boot)")

    a = ap.parse_args(argv)
    if a.cmd == "ping":
        for ag in ambos():
            try:
                s = ag.status()
                extra = f" ({s['erro']})" if "erro" in s else ""
                print(f"{ag.motor}: {s.get('versao', '?')} variante={s.get('variante')} "
                      f"núcleos={s.get('cpus')} rss={s.get('rss_gb', 0):.2f} GB{extra}")
            except Exception as ex:
                print(f"{ag.motor}: ERRO {ex}")
    elif a.cmd == "variantes":
        tabela([["variante", "motor", "o que muda"]] + [[k, v[0], v[2]] for k, v in variantes.VARIANTES.items()])
    elif a.cmd == "gen":
        from . import dados
        dados.gen(a.sf, a.formato, a.tabelas)
    elif a.cmd == "check":
        from . import check
        res = check.run(a.sf, variantes.lista(a.variantes), consultas.lista(a.consultas))
        print(f"\nresultados: {res.save()}")
    elif a.cmd == "sql":
        ag = de(a.variante)
        ag.usa(a.variante)
        r = ag.sql(_consulta(a.consulta, ag.motor), sf=a.sf, modo="resultado", limite=a.limite)
        if "erro" in r:
            sys.exit(f"ERRO ({a.variante}): {r['erro']}")
        tabela([r["colunas"]] + r["dados"])
        print(f"  ({r['linhas']} linhas, {r['exec_ms']:.0f} ms no motor, {r['e2e_ms']:.0f} ms de ponta a ponta)")
    elif a.cmd == "explain":
        ag = de(a.variante)
        ag.usa(a.variante)
        r = ag.sql(_consulta(a.consulta, ag.motor), sf=a.sf, modo="analyze" if a.analyze else "explain")
        if "erro" in r:
            sys.exit(f"ERRO ({a.variante}): {r['erro']}")
        print(r["plano"])
        extra = {k: r[k] for k in ("exec_ms", "spill_bytes", "comet_ops", "jvm_ops") if k in r}
        print(json.dumps(extra))
    elif a.cmd == "restart":
        ag = de(a.variante)
        print(json.dumps(ag.reiniciar(a.variante), ensure_ascii=False, indent=1))
    elif a.cmd == "reset":
        for v in ("df", "spark"):
            de(v).reiniciar(v)
            print(f"  {v}: de fábrica")
    elif a.cmd == "dropcache":
        for ag in ambos():
            print(f"  {ag.motor}: cache de páginas esvaziado em {ag.drop_caches()['segundos']} s")
    elif a.cmd == "run":
        mod = importlib.import_module(f".experiments.{a.exp.lower()}", __package__)
        print(mod.__doc__.strip().splitlines()[0])
        res = mod.run(a)
        print(f"\nresultados: {res.save()}")


if __name__ == "__main__":
    try:
        sys.exit(main())
    except MotorErro as e:
        sys.exit(f"ERRO do agente: {e}")
    except KeyboardInterrupt:
        sys.exit(130)
