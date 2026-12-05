"""As variantes da comparação. Cada uma é um processo de motor com uma configuração.

A variante "padrão" de cada motor é a configuração de fábrica, com UM desvio anunciado:
o Spark local começa com spark.driver.memory = 1 GB, e com isso nem roda o SF10. Damos 12 GB
(dos 16 GB da máquina) ao Spark, e o DataFusion usa a memória que precisar (o padrão dele é sem limite).
"""
import os

COMET_JAR = os.environ.get("COMET_JAR", "/opt/comet/comet.jar")

COMET = {
    "spark.jars": COMET_JAR,
    "spark.driver.extraClassPath": COMET_JAR,
    "spark.executor.extraClassPath": COMET_JAR,
    "spark.plugins": "org.apache.spark.CometPlugin",
    "spark.shuffle.manager": "org.apache.spark.sql.comet.execution.shuffle.CometShuffleManager",
    "spark.comet.exec.shuffle.enabled": "true",
    # o Comet executa fora do heap da JVM: dos 12 GB, 6 ficam no heap e 6 na memória off-heap
    "spark.memory.offHeap.enabled": "true",
    "spark.memory.offHeap.size": "6g",
    "spark.driver.memory": "6g",
    "spark.comet.explainFallback.enabled": "true",
}

VARIANTES = {
    # nome: (motor, configuração, descrição)
    "df": ("datafusion", {}, "DataFusion de fábrica"),
    "df-ajustado": ("datafusion", {
        "datafusion.execution.parquet.pushdown_filters": "true",
        "datafusion.execution.parquet.reorder_filters": "true",
    }, "filtros aplicados durante a leitura do Parquet (vem DESLIGADO de fábrica)"),
    "spark": ("spark", {"spark.driver.memory": "12g"}, "Spark de fábrica + driver de 12 GB (desvio anunciado)"),
    "spark-ajustado": ("spark", {
        "spark.driver.memory": "12g",
        "spark.sql.shuffle.partitions": "{nucleos2}",       # 2 × núcleos, em vez de 200
        "spark.sql.autoBroadcastJoinThreshold": "64MB",     # em vez de 10 MB
    }, "shuffle com 2 × núcleos partições e broadcast até 64 MB"),
    "comet": ("spark", COMET, "o mesmo Spark, com operadores nativos do DataFusion (Apache DataFusion Comet)"),
    # variantes usadas em experimentos específicos
    "spark-sem-aqe": ("spark", {"spark.driver.memory": "12g", "spark.sql.adaptive.enabled": "false"},
                      "Spark sem o Adaptive Query Execution (E4)"),
    "df-2g": ("datafusion", {"memoria_gb": "2"}, "DataFusion com limite de 2 GB e spill para disco (E6)"),
    "spark-2g": ("spark", {"spark.driver.memory": "2g"}, "Spark com heap de 2 GB (E6)"),
    "comet-2g": ("spark", dict(COMET, **{"spark.driver.memory": "1g", "spark.memory.offHeap.size": "1g"}),
                 "Comet com 1 GB de heap + 1 GB off-heap (E6)"),
    "spark-cluster": ("spark", {"master": "spark://127.0.0.1:7077", "spark.driver.memory": "2g",
                                "spark.executor.memory": "5g", "spark.executor.cores": "1", "spark.cores.max": "2",
                                "spark.task.maxFailures": "4"},
                      "Spark standalone: 2 workers de 1 núcleo nesta máquina (E11)"),
}

PRINCIPAIS = ["df", "df-ajustado", "spark", "spark-ajustado", "comet"]


def motor(nome):
    if nome not in VARIANTES:
        raise SystemExit(f"variante desconhecida: {nome} (opções: {', '.join(VARIANTES)})")
    return VARIANTES[nome][0]


def conf(nome, nucleos=2):
    m, c, _ = VARIANTES[nome]
    return {k: v.format(nucleos2=2 * nucleos) if isinstance(v, str) else v for k, v in c.items()}


def lista(texto):
    return [v.strip() for v in (texto or "").split(",") if v.strip()]
