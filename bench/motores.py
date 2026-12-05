"""Cliente dos agentes das máquinas dos motores (o hub nunca roda motor: só manda SQL e mede)."""
import time

import httpx

from . import config, variantes
from .util import now


class MotorErro(Exception):
    pass


class Agente:
    def __init__(self, motor):
        self.motor = motor
        self.url = config.DATAFUSION_AGENTE if motor == "datafusion" else config.SPARK_AGENTE
        self.node = config.DATAFUSION_NODE if motor == "datafusion" else config.SPARK_NODE
        self.client = httpx.Client(base_url=self.url, timeout=httpx.Timeout(7200, connect=10))

    def status(self):
        return self._get("/status")

    def _get(self, path, **params):
        r = self.client.get(path, params=params)
        if r.status_code != 200:
            raise MotorErro(r.json().get("erro", r.text))
        return r.json()

    def _post(self, path, obj, timeout=None):
        r = self.client.post(path, json=obj, **({"timeout": timeout} if timeout else {}))
        if r.status_code != 200:
            try:
                raise MotorErro(r.json().get("erro", r.text))
            except ValueError:
                raise MotorErro(r.text)
        return r.json()

    def sql(self, q, sf=1, modo="medir", limite=1000, fonte="parquet", client=None):
        """Roda uma consulta; devolve o JSON do agente + e2e_ms (medido aqui, no hub)."""
        c = client or self.client
        t0 = now()
        r = c.post("/sql", json={"sql": q, "sf": sf, "modo": modo, "limite": limite, "fonte": fonte})
        out = r.json()
        out["e2e_ms"] = (now() - t0) * 1000
        return out

    def reiniciar(self, variante, conf=None):
        if conf is None:
            conf = variantes.conf(variante, self.status().get("cpus", 2))
        return self._post("/reiniciar", {"variante": variante, "conf": conf})

    def usa(self, variante, verbose=True):
        """Garante que o processo do motor está na variante pedida (reinicia só se precisar)."""
        st = self.status()
        if st.get("variante") == variante and "erro" not in st:
            return st
        if verbose:
            print(f"  [{time.strftime('%T')}] {self.motor}: subindo a variante {variante}...", flush=True)
        info = self.reiniciar(variante)
        if verbose:
            print(f"  [{time.strftime('%T')}] {self.motor} {info.get('versao')} pronto em {info.get('segundos')} s", flush=True)
        return info

    def gerar(self, sf, formato="parquet", tabelas=None):
        return self._post("/gerar", {"sf": sf, "formato": formato, "tabelas": tabelas})

    def manifesto(self, sf, formato="parquet"):
        return self._get("/manifesto", sf=sf, formato=formato)

    def frio(self, programa, q, sf=1, reps=1):
        return self._post("/frio", {"programa": programa, "sql": q, "sf": sf, "reps": reps})

    def drop_caches(self):
        return self._post("/drop-caches", {})

    def cluster(self, workers):
        return self._post("/cluster", {"workers": workers})

    def matar(self, alvo):
        return self._post("/matar", {"alvo": alvo})

    def preparar(self, nome, sf):
        return self._post("/preparar", {"nome": nome, "sf": sf})

    def s3(self, sf):
        return self._post("/s3", {"sf": sf})


def de(variante):
    return Agente(variantes.motor(variante))


def ambos():
    return [Agente("datafusion"), Agente("spark")]
