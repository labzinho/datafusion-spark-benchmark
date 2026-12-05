"""Partida a frio (E1): um processo novo que cria a sessão, registra as tabelas e roda a consulta N vezes.

  python frio.py datafusion-python|pyspark <sf> <reps>   (a consulta vem na variável FRIO_SQL)

Imprime uma linha JSON: partida_ms (import + sessão pronta), registro_ms e consultas_ms (uma por repetição).
O agente mede, por fora, o tempo total do processo.
"""
import json
import os
import sys
import time

t_inicio = time.perf_counter()
programa, sf, reps = sys.argv[1], sys.argv[2], int(sys.argv[3])
# a consulta vem numa variável de ambiente: o spark-submit não repassa a entrada padrão ao script Python
sql = os.environ["FRIO_SQL"].strip().rstrip(";")
pasta = os.path.join(os.environ.get("DADOS", "/dados"), "tpch", f"sf{sf}")
TABELAS = ("customer", "lineitem", "nation", "orders", "part", "partsupp", "region", "supplier")

if programa == "datafusion-python":
    from datafusion import SessionContext
    ctx = SessionContext()
    t_sessao = time.perf_counter()
    for t in TABELAS:
        ctx.register_parquet(t, f"{pasta}/{t}.parquet")
    t_reg = time.perf_counter()

    def roda():
        for _ in ctx.sql(sql).execute_stream():
            pass
else:
    from pyspark.sql import SparkSession
    b = SparkSession.builder.appName("frio")
    if not os.environ.get("MOTOR_SUBMIT"):
        b = b.master("local[*]").config("spark.driver.memory", "12g")
    spark = b.config("spark.ui.showConsoleProgress", "false").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    t_sessao = time.perf_counter()
    for t in TABELAS:
        spark.read.parquet(f"{pasta}/{t}.parquet").createOrReplaceTempView(t)
    t_reg = time.perf_counter()

    def roda():
        spark.sql(sql).write.format("noop").mode("overwrite").save()

tempos = []
for _ in range(reps):
    t0 = time.perf_counter()
    roda()
    tempos.append((time.perf_counter() - t0) * 1000)

print(json.dumps({"partida_ms": (t_sessao - t_inicio) * 1000, "registro_ms": (t_reg - t_sessao) * 1000,
                  "consultas_ms": tempos}), flush=True)
