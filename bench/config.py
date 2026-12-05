"""Endereços das máquinas dos motores e caminhos do harness (lidos do ambiente)."""
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RESULTS = Path(os.environ.get("BENCH_RESULTS", ROOT / "results"))
SQL = ROOT / "sql"

# agente de cada máquina de motor (porta 7000) e o node_exporter dela (porta 9100)
DATAFUSION_HOST = os.environ.get("DATAFUSION_HOST", "localhost")
SPARK_HOST = os.environ.get("SPARK_HOST", "localhost")
DATAFUSION_AGENTE = os.environ.get("DATAFUSION_AGENTE", f"http://{DATAFUSION_HOST}:7000")
SPARK_AGENTE = os.environ.get("SPARK_AGENTE", f"http://{SPARK_HOST}:7000")
DATAFUSION_NODE = os.environ.get("DATAFUSION_NODE", f"http://{DATAFUSION_HOST}:9100/metrics")
SPARK_NODE = os.environ.get("SPARK_NODE", f"http://{SPARK_HOST}:9100/metrics")

# bucket S3 da sessão (E8); vazio = a parte do S3 é pulada
BUCKET = os.environ.get("BUCKET", "")
