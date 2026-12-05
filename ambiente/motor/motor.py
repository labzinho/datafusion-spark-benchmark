"""Processo do motor: UMA sessão viva (SessionContext do DataFusion ou SparkSession do Spark).

Quem inicia este processo é o agente (agente.py), com as variáveis:
  MOTOR        datafusion | spark
  MOTOR_CONF   JSON com a variante e as configurações, ex.:
               {"variante": "df-ajustado", "conf": {"datafusion.execution.parquet.pushdown_filters": "true"}}
  MOTOR_PORTA  porta local (padrão 7100; só 127.0.0.1)
  DADOS        pasta dos dados (padrão /dados)

Rotas (JSON, só para o agente):
  GET  /info                 motor, versão, variante e configurações em vigor
  POST /sql                  {"sql", "sf", "modo": medir|resultado|explain|analyze, "limite", "fonte"}

O tempo `exec_ms` é medido AQUI DENTRO, em volta da execução: não inclui a partida do processo
nem o HTTP. No modo `medir` o resultado é executado por inteiro e descartado no próprio motor
(DataFusion: lê todos os lotes do stream; Spark: grava no formato `noop`), para não medir a
conversão de linhas para Python.
"""
import json
import os
import re
import threading
import time
import traceback
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

MOTOR = os.environ.get("MOTOR", "datafusion")
CFG = json.loads(os.environ.get("MOTOR_CONF") or "{}")
VARIANTE = CFG.get("variante", "padrao")
CONF = {k: str(v) for k, v in (CFG.get("conf") or {}).items()}
DADOS = os.environ.get("DADOS", "/dados")
TABELAS = ("customer", "lineitem", "nation", "orders", "part", "partsupp", "region", "supplier")


def tabelas(sf, fonte):
    """As 8 do TPC-H + as derivadas que o `bench` criar na pasta (ex.: lineitem_ord, no E2)."""
    import glob
    extras = []
    if fonte == "parquet":
        extras = sorted(os.path.basename(p)[:-8] for p in glob.glob(f"{pasta(sf)}/*.parquet"))
    return list(dict.fromkeys(list(TABELAS) + extras))
_lock = threading.Lock()


def pasta(sf, fonte="parquet"):
    """fonte: parquet (padrão), csv ou s3 (E8)."""
    if fonte == "s3":
        return f"s3a://{os.environ['BUCKET']}/tpch/sf{sf}" if MOTOR == "spark" else f"s3://{os.environ['BUCKET']}/tpch/sf{sf}"
    return f"{DADOS}/tpch/sf{sf}" + ("-csv" if fonte == "csv" else "")


def _arrow_json(tab, limite):
    """Tabela Arrow → (colunas, linhas) com tipos simples, para o JSON."""
    cols = tab.column_names
    linhas = []
    for r in tab.slice(0, limite).to_pylist():
        linhas.append([_simples(r[c]) for c in cols])
    return cols, linhas


def _simples(v):
    import datetime
    import decimal
    if isinstance(v, decimal.Decimal):
        return float(v)
    if isinstance(v, (datetime.date, datetime.datetime)):
        return v.isoformat()
    if isinstance(v, float) and v != v:
        return "NaN"
    if isinstance(v, float) and v in (float("inf"), float("-inf")):
        return str(v)
    return v


# ============================================================================ DataFusion

class DataFusion:
    def __init__(self):
        import datafusion
        from datafusion import RuntimeEnvBuilder, SessionConfig, SessionContext
        self.versao = datafusion.__version__
        cfg = SessionConfig().set("datafusion.catalog.information_schema", "true")
        for k, v in CONF.items():
            if k.startswith("datafusion."):
                cfg = cfg.set(k, v)
        rt = RuntimeEnvBuilder()
        if CONF.get("memoria_gb"):
            # E6: limite de memória com spill para disco (o padrão é não ter limite)
            rt = rt.with_disk_manager_os().with_fair_spill_pool(int(float(CONF["memoria_gb"]) * 2**30))
        self.ctx = SessionContext(cfg, rt)
        self._udfs()
        self.sf = None
        self.fonte = None

    def _udfs(self):
        """E9: a mesma conta como UDF Python linha a linha e como UDF vetorizada (Arrow)."""
        import pyarrow as pa
        import pyarrow.compute as pc
        from datafusion import udf

        def linha(p, d, t):  # recebe arrays Arrow, mas faz a conta valor a valor, em Python
            return pa.array([None if a is None else round(a * (1 - b) * (1 + c), 2)
                             for a, b, c in zip(p.to_pylist(), d.to_pylist(), t.to_pylist())], pa.float64())

        def vetor(p, d, t):  # a conta inteira em funções do Arrow (C++), sem laço em Python
            return pc.round(pc.multiply(pc.multiply(p, pc.subtract(1, d)), pc.add(1, t)), 2)

        for nome, fn in (("liquido_linha", linha), ("liquido_vetor", vetor)):
            self.ctx.register_udf(udf(fn, [pa.float64()] * 3, pa.float64(), "immutable", name=nome))

    def info(self):
        return {"motor": "datafusion", "versao": self.versao, "variante": VARIANTE, "conf": CONF,
                "paralelismo": _df_conf(self.ctx, "datafusion.execution.target_partitions"),
                "pushdown_filters": _df_conf(self.ctx, "datafusion.execution.parquet.pushdown_filters")}

    def registra(self, sf, fonte):
        lista = tabelas(sf, fonte)
        if (sf, fonte, lista) == (self.sf, self.fonte, getattr(self, "lista", None)):
            return  # nada mudou (uma tabela derivada nova, como a do E2, força registrar de novo)
        if fonte == "s3" and not getattr(self, "_s3", False):
            from datafusion.object_store import AmazonS3
            self.ctx.register_object_store("s3://", AmazonS3(bucket_name=os.environ["BUCKET"],
                                                             region=os.environ.get("AWS_REGION", "us-east-1"),
                                                             **_s3_extra()), None)
            self._s3 = True
        for t in lista:
            try:
                self.ctx.deregister_table(t)
            except Exception:
                pass
            if fonte == "csv":
                self.ctx.register_csv(t, f"{pasta(sf, fonte)}/{t}.csv", has_header=True)
            else:
                self.ctx.register_parquet(t, f"{pasta(sf, fonte)}/{t}.parquet")
        self.sf, self.fonte, self.lista = sf, fonte, lista

    def sql(self, q, modo, limite):
        out = {}
        if modo in ("explain", "analyze"):
            t0 = time.perf_counter()
            tab = self.ctx.sql(("EXPLAIN ANALYZE " if modo == "analyze" else "EXPLAIN ") + q).to_arrow_table()
            out["exec_ms"] = (time.perf_counter() - t0) * 1000
            out["plano"] = "\n".join(f"{a}\n{b}" for a, b in zip(tab.column(0).to_pylist(), tab.column(1).to_pylist()))
            if modo == "analyze":
                out["spill_bytes"] = sum(int(x) for x in re.findall(r"spilled_bytes=(\d+)", out["plano"]))
            return out
        t0 = time.perf_counter()
        df = self.ctx.sql(q)
        if modo == "resultado":
            tab = df.to_arrow_table()
            out["exec_ms"] = (time.perf_counter() - t0) * 1000
            out["linhas"] = tab.num_rows
            out["colunas"], out["dados"] = _arrow_json(tab, limite)
        else:
            n = 0
            for lote in df.execute_stream():
                n += lote.to_pyarrow().num_rows
            out["exec_ms"] = (time.perf_counter() - t0) * 1000
            out["linhas"] = n
        return out


def _df_conf(ctx, chave):
    try:
        return ctx.sql(f"SELECT value FROM information_schema.df_settings WHERE name = '{chave}'").to_pylist()[0]["value"]
    except Exception:
        return None


def _s3_extra():
    """Credenciais do S3 para o DataFusion: as do ambiente, se houver; senão o perfil da instância (IMDS)."""
    extra = {}
    for k_env, k in (("AWS_ACCESS_KEY_ID", "access_key_id"), ("AWS_SECRET_ACCESS_KEY", "secret_access_key")):
        if os.environ.get(k_env):
            extra[k] = os.environ[k_env]
    if os.environ.get("S3_ENDPOINT"):  # execução local: MinIO
        extra["endpoint"] = os.environ["S3_ENDPOINT"]
        extra["allow_http"] = True
    return extra


# ============================================================================ Spark

class Spark:
    def __init__(self):
        from pyspark.sql import SparkSession
        b = SparkSession.builder.appName(f"bench-{VARIANTE}")
        b = b.master(CONF.pop("master", None) or os.environ.get("SPARK_MASTER", "local[*]"))
        for k, v in CONF.items():
            if k.startswith("spark."):
                b = b.config(k, v)
        b = b.config("spark.ui.showConsoleProgress", "false")
        self.spark = b.getOrCreate()
        self.spark.sparkContext.setLogLevel("ERROR")
        self._udfs()
        self.jvm = self.spark._jvm
        self.versao = self.spark.version
        self.sf = None
        self.fonte = None

    def _udfs(self):
        """E9: UDF Python linha a linha (@udf) e vetorizada (@pandas_udf, em lotes Arrow)."""
        import pandas as pd
        from pyspark.sql.functions import pandas_udf
        from pyspark.sql.types import DoubleType

        def linha(p, d, t):
            return None if p is None else round(p * (1 - d) * (1 + t), 2)

        @pandas_udf("double")
        def vetor(p: pd.Series, d: pd.Series, t: pd.Series) -> pd.Series:
            return (p * (1 - d) * (1 + t)).round(2)

        self.spark.udf.register("liquido_linha", linha, DoubleType())
        self.spark.udf.register("liquido_vetor", vetor)

    def info(self):
        sc = self.spark.sparkContext
        return {"motor": "spark", "versao": self.versao, "variante": VARIANTE, "conf": CONF,
                "master": sc.master, "paralelismo": sc.defaultParallelism,
                "comet": "CometPlugin" in (sc.getConf().get("spark.plugins") or ""),
                "ui": sc.uiWebUrl}

    def registra(self, sf, fonte):
        lista = tabelas(sf, fonte)
        if (sf, fonte, lista) == (self.sf, self.fonte, getattr(self, "lista", None)):
            return  # nada mudou (uma tabela derivada nova, como a do E2, força registrar de novo)
        for t in lista:
            if fonte == "csv":
                df = self.spark.read.option("header", True).option("inferSchema", True).csv(f"{pasta(sf, fonte)}/{t}.csv")
            else:
                df = self.spark.read.parquet(f"{pasta(sf, fonte)}/{t}.parquet")
            df.createOrReplaceTempView(t)
        self.sf, self.fonte, self.lista = sf, fonte, lista

    def jvm_mem(self):
        """Heap usada e GC acumulado, lidos de dentro da JVM (MXBeans): o agente consulta a cada 1 s.
        (Não use o jstat: cada chamada sobe uma JVM nova e rouba CPU do motor.)"""
        mf = self.jvm.java.lang.management.ManagementFactory
        return {"heap_bytes": mf.getMemoryMXBean().getHeapMemoryUsage().getUsed(), "gc_ms": self._gc_ms()}

    def _gc_ms(self):
        mf = self.jvm.java.lang.management.ManagementFactory
        return sum(b.getCollectionTime() for b in mf.getGarbageCollectorMXBeans())

    def _spill(self):
        """Bytes despejados em disco por todas as stages até agora (API REST da Spark UI)."""
        try:
            sc = self.spark.sparkContext
            url = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}/stages"
            return sum(s.get("diskBytesSpilled", 0) for s in json.load(urllib.request.urlopen(url, timeout=10)))
        except Exception:
            return None

    def sql(self, q, modo, limite):
        out = {}
        # o spill vem da API REST da Spark UI e fica mais caro a cada stage: só no modo analyze
        gc0, sp0 = self._gc_ms(), (self._spill() if modo == "analyze" else None)
        t0 = time.perf_counter()
        df = self.spark.sql(q)
        if modo == "explain":
            out["plano"] = df._jdf.queryExecution().explainString(
                self.jvm.org.apache.spark.sql.execution.ExplainMode.fromString("formatted"))
        elif modo == "analyze":
            # o Spark não tem EXPLAIN ANALYZE: executamos e mostramos o plano FINAL (depois do AQE)
            df.write.format("noop").mode("overwrite").save()
            qe = self._ultima_execucao()
            out["plano"] = qe or df._jdf.queryExecution().executedPlan().toString()
        elif modo == "resultado":
            tab = df.toArrow()
            out["linhas"] = tab.num_rows
            out["colunas"], out["dados"] = _arrow_json(tab, limite)
        else:
            df.write.format("noop").mode("overwrite").save()
        out["exec_ms"] = (time.perf_counter() - t0) * 1000
        out["gc_ms"] = self._gc_ms() - gc0
        sp1 = self._spill() if sp0 is not None else None
        if sp0 is not None and sp1 is not None:
            out["spill_bytes"] = sp1 - sp0
        if modo in ("medir", "analyze") and "comet" in VARIANTE:
            out.update(self._comet_ops())
        return out

    def _ultima_execucao(self):
        try:
            sqls = self.spark._jsparkSession.sharedState().statusStore().executionsList()
            ult = sqls.apply(sqls.size() - 1)
            return ult.physicalPlanDescription()
        except Exception:
            return None

    def _comet_ops(self):
        """Quantos operadores do plano final rodaram no Comet (nativos) e quantos ficaram na JVM."""
        plano = self._ultima_execucao() or ""
        corpo = plano.split("\n\n")[0]
        ops = re.findall(r"^[\s+:\-*()0-9]*([A-Z][A-Za-z]+)", corpo, re.M)
        ops = [o for o in ops if o not in ("AdaptiveSparkPlan", "Arguments", "Output", "Input", "ReadSchema")]
        nativos = sum(o.startswith("Comet") for o in ops)
        return {"comet_ops": nativos, "jvm_ops": len(ops) - nativos}


# ============================================================================ HTTP

class H(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True

    def _json(self, code, obj):
        body = json.dumps(obj, default=str).encode()
        self.send_response(code)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/info":
            return self._json(200, M.info())
        if self.path == "/jvm":
            return self._json(200, M.jvm_mem() if hasattr(M, "jvm_mem") else {})
        self._json(404, {"erro": "rota desconhecida"})

    def do_POST(self):
        n = int(self.headers.get("content-length") or 0)
        req = json.loads(self.rfile.read(n) or b"{}")
        if self.path != "/sql":
            return self._json(404, {"erro": "rota desconhecida"})
        try:
            with _lock:  # registrar tabelas é raro e não pode correr junto com outra troca
                M.registra(req.get("sf", 1), req.get("fonte", "parquet"))
            return self._json(200, M.sql(req["sql"], req.get("modo", "medir"), int(req.get("limite", 1000))))
        except Exception as e:
            msg = str(e).strip().splitlines()
            return self._json(200, {"erro": (msg[0] if msg else type(e).__name__)[:2000],
                                    "detalhe": traceback.format_exc()[-4000:]})

    def log_message(self, *a):
        pass


if __name__ == "__main__":
    M = DataFusion() if MOTOR == "datafusion" else Spark()
    print(f"motor pronto: {MOTOR} {M.versao} ({VARIANTE})", flush=True)
    ThreadingHTTPServer(("127.0.0.1", int(os.environ.get("MOTOR_PORTA", "7100"))), H).serve_forever()
