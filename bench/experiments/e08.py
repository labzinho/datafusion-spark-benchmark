"""E8. Formato e lugar do dado: Parquet em disco local, CSV em disco local e Parquet no S3."""
import time

from .. import config, consultas, variantes
from ..motores import ambos
from ..util import Results
from .comum import mede, prepara

HADOOP_AWS = "org.apache.hadoop:hadoop-aws:3.5.0"  # a mesma versão do Hadoop que vem no PySpark 4.2


def _variante_s3(v):
    """Spark lendo s3a:// precisa do conector hadoop-aws (baixado do Maven Central na partida)."""
    if not v.startswith(("spark", "comet")):
        return v, None
    conf = variantes.conf(v)
    conf["spark.jars.packages"] = HADOOP_AWS
    conf["spark.hadoop.fs.s3a.aws.credentials.provider"] = \
        "software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider"
    import os
    if os.environ.get("S3_ENDPOINT"):  # execução local: MinIO
        conf["spark.hadoop.fs.s3a.endpoint"] = os.environ["S3_ENDPOINT"]
        conf["spark.hadoop.fs.s3a.path.style.access"] = "true"
    return f"{v}-s3", conf


def run(a):
    res = Results("e08")
    sf = a.sf or 1
    print(f"  [{time.strftime('%T')}] gerando o CSV do SF{sf} nas duas máquinas (só na primeira vez)...", flush=True)
    for ag in ambos():
        ag.gerar(sf, "csv")
    fontes = ["parquet", "csv"]
    if config.BUCKET:
        print(f"  [{time.strftime('%T')}] enviando o Parquet do SF{sf} para s3://{config.BUCKET}/tpch/sf{sf}/...", flush=True)
        ambos()[0].s3(sf)
        fontes.append("s3")
    else:
        print("  (sem BUCKET: a parte do S3 fica de fora)")
    qs = {f"q{n}": n for n in (consultas.lista(a.consultas) if a.consultas else [1, 6])}
    for v in variantes.lista(a.variantes) or ["df", "spark"]:
        for fonte in fontes:
            nome, conf = _variante_s3(v) if fonte == "s3" else (v, None)
            ag = prepara(v) if conf is None else None
            if conf is not None:
                from ..motores import de
                ag = de(v)
                if ag.status().get("variante") != nome:
                    print(f"  [{time.strftime('%T')}] {ag.motor}: subindo {nome} (baixa o hadoop-aws na 1ª vez)...", flush=True)
                    ag.reiniciar(nome, conf)
            for qn, n in qs.items():
                m = mede(ag, consultas.tpch(n, ag.motor), sf=sf, fonte=fonte, reps=a.reps, warmup=a.warmup,
                         rotulo=f"{v} {fonte} {qn}")
                if "erro" in m:
                    res.add(v, f"{qn} {fonte}", erro=m["erro"][:150])
                    continue
                res.add(v, f"{qn} {fonte}", exec_ms=m["exec_ms"], cpu_pct=m.get("cpu_pct", float("nan")),
                        mb_lidos=m.get("bytes_lidos", 0) / 1e6)
    res.table(["exec_ms", "cpu_pct", "mb_lidos", "erro"], cab=("variante", "consulta e fonte"))
    return res
