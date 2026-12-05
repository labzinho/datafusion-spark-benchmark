"""Gera os dashboards do Grafana:  python3 ambiente/config/grafana/gerar_dashboards.py

  Recursos     CPU, memória e disco das duas máquinas de motor, lado a lado
  JVM × Rust   RSS do processo de cada motor, heap e coleta de lixo da JVM do Spark, consultas em curso
"""
import json
import pathlib

OUT = pathlib.Path(__file__).resolve().parent / "dashboards"
PROM = {"type": "prometheus", "uid": "prometheus"}


def painel(pid, titulo, x, y, w, h, alvos, unidade=None, extra_defaults=None, descricao=""):
    d = {"unit": unidade} if unidade else {}
    d.update(extra_defaults or {})
    return {"id": pid, "type": "timeseries", "title": titulo, "description": descricao, "datasource": PROM,
            "gridPos": {"x": x, "y": y, "w": w, "h": h}, "targets": alvos,
            "fieldConfig": {"defaults": d, "overrides": []}, "options": {"legend": {"displayMode": "list"}}}


def q(expr, leg="{{maquina}}", ref="A"):
    return {"refId": ref, "datasource": PROM, "expr": expr, "legendFormat": leg}


def dash(uid, titulo, paineis):
    return {"uid": uid, "title": titulo, "schemaVersion": 39, "refresh": "5s", "editable": True,
            "time": {"from": "now-30m", "to": "now"}, "panels": paineis, "tags": ["laboratorio"]}


def recursos():
    return dash("recursos", "Recursos (máquinas dos motores)", [
        painel(1, "CPU (%)", 0, 0, 12, 9, [q(
            '100 * (1 - sum by (maquina) (rate(node_cpu_seconds_total{mode=~"idle|iowait"}[10s])) '
            '/ sum by (maquina) (rate(node_cpu_seconds_total[10s])))')], "percent", {"min": 0, "max": 100}),
        painel(2, "Memória usada", 12, 0, 12, 9, [q("node_memory_MemTotal_bytes - node_memory_MemAvailable_bytes")],
               "bytes"),
        painel(3, "Leitura de disco", 0, 9, 12, 9, [q("sum by (maquina) (rate(node_disk_read_bytes_total[10s]))")],
               "Bps", descricao="Com o page cache quente, fica perto de zero: os arquivos já estão na memória do SO."),
        painel(4, "Escrita em disco (spill, geração de dados)", 12, 9, 12, 9,
               [q("sum by (maquina) (rate(node_disk_written_bytes_total[10s]))")], "Bps"),
    ])


def jvm_rust():
    return dash("jvm-rust", "JVM × Rust (processo de cada motor)", [
        painel(1, "Memória residente (RSS) do processo do motor", 0, 0, 12, 9,
               [q("bench_motor_rss_bytes", "{{maquina}} ({{variante}})")], "bytes",
               descricao="Python + motor. No Spark inclui a JVM inteira (heap, off-heap, metaspace, threads)."),
        painel(2, "Heap usada pela JVM do Spark", 12, 0, 12, 9,
               [q("bench_jvm_heap_usada_bytes", "heap usada"),
                q("bench_motor_rss_bytes{maquina=\"spark\"}", "RSS do processo", "B")], "bytes",
               descricao="O dente de serra é a coleta de lixo. O DataFusion não tem heap gerenciada nem GC."),
        painel(3, "Tempo em coleta de lixo (ms por segundo)", 0, 9, 12, 9,
               [q("1000 * rate(bench_jvm_gc_segundos_total[10s])", "GC do Spark")], "ms"),
        painel(4, "Consultas em curso", 12, 9, 12, 9, [q("bench_motor_consultas_em_curso")], "short"),
    ])


if __name__ == "__main__":
    OUT.mkdir(parents=True, exist_ok=True)
    for nome, d in (("recursos", recursos()), ("jvm-rust", jvm_rust())):
        (OUT / f"{nome}.json").write_text(json.dumps(d, indent=2, ensure_ascii=False))
        print("ok", nome)
