"""E7. Consultas curtas com 1, 4 e 16 usuários simultâneos: p50, p95, p99 e vazão."""
import random
import threading
import time

import httpx

from .. import consultas, variantes
from ..util import Results, pct
from .comum import prepara


def _usuario(ag, qs, sf, fim, lat, erros, seed):
    rnd = random.Random(seed)
    with httpx.Client(base_url=ag.url, timeout=600) as c:
        while time.time() < fim:
            nome = rnd.choice(list(qs))
            q = qs[nome][ag.motor].format(k=rnd.randrange(1, 6_000_000 * sf, 32) | 1, ano=rnd.randrange(1993, 1998),
                                          cliente=rnd.randrange(1, 150_000 * sf))
            r = ag.sql(q, sf=sf, client=c)
            (erros if "erro" in r else lat).append(r.get("e2e_ms"))


def run(a):
    res = Results("e07")
    sf = a.sf or 10
    qs = consultas.arquivo("extra/e07.sql")
    for v in variantes.lista(a.variantes) or ["df", "spark", "comet"]:
        ag = prepara(v)
        for n in (int(x) for x in a.usuarios.split(",")):
            _usuario(ag, qs, sf, time.time() + 3, [], [], 0)  # aquecimento
            lat, erros = [], []
            fim = time.time() + a.duracao
            ts = [threading.Thread(target=_usuario, args=(ag, qs, sf, fim, lat, erros, i)) for i in range(n)]
            for t in ts:
                t.start()
            for t in ts:
                t.join()
            p = pct(lat)
            print(f"  [{time.strftime('%T')}] {v} {n} usuários: {len(lat)} consultas, p50 {p['p50']:.0f} ms", flush=True)
            res.add(v, f"{n} usuários", consultas_s=len(lat) / a.duracao, p50_ms=p["p50"], p95_ms=p["p95"],
                    p99_ms=p["p99"], erros=len(erros))
    res.table(["consultas_s", "p50_ms", "p95_ms", "p99_ms", "erros"], cab=("variante", "concorrência"))
    return res
