"""bench gen: cada máquina de motor gera o TPC-H localmente (tpchgen-cli, mesma versão, mesma seed)
e o hub confere, arquivo por arquivo, que os bytes são IDÊNTICOS (sha256)."""
import time
from concurrent.futures import ThreadPoolExecutor

from .motores import ambos
from .util import tabela


def gen(sf, formato="parquet", tabelas=None):
    ags = ambos()
    print(f"  [{time.strftime('%T')}] gerando TPC-H SF{sf} ({formato}) nas duas máquinas...", flush=True)
    t0 = time.time()
    with ThreadPoolExecutor(2) as ex:
        mans = list(ex.map(lambda a: a.gerar(sf, formato, tabelas), ags))
    print(f"  [{time.strftime('%T')}] pronto em {time.time() - t0:.0f} s")
    return confere(sf, mans)


def confere(sf, mans=None, formato="parquet"):
    ags = ambos()
    mans = mans or [a.manifesto(sf, formato) for a in ags]
    linhas = [["arquivo", "MB", "sha256 (datafusion)", "sha256 (spark)", "iguais"]]
    ok = True
    for nome in sorted(set(mans[0]) | set(mans[1])):
        a, b = mans[0].get(nome, {}), mans[1].get(nome, {})
        igual = bool(a) and a.get("sha256") == b.get("sha256")
        ok &= igual
        linhas.append([nome, (a or b).get("bytes", 0) / 1e6, a.get("sha256", "—")[:12], b.get("sha256", "—")[:12], igual])
    tabela(linhas)
    print("  os dois motores vão ler EXATAMENTE os mesmos bytes" if ok else
          "  ATENÇÃO: os arquivos diferem entre as máquinas; a comparação não vale até resolver isso")
    return ok
