"""Agente da máquina de um motor (porta 7000, aberta só para o Security Group do lab).

O DataFusion e o Spark são BIBLIOTECAS, não servidores. Este agente mantém um processo filho
(motor.py) com UMA sessão viva e atende o hub:

  GET  /status                       motor, versão, variante e configurações do processo atual
  GET  /metrics                      métricas para o Prometheus (RSS, heap e GC da JVM, consultas em curso)
  POST /sql {sql, sf, modo, ...}     repassa ao motor e acrescenta RSS de pico, CPU e bytes lidos do processo
  POST /reiniciar {variante, conf}   encerra o processo do motor e sobe outro com a nova configuração
  POST /gerar {sf, formato}          gera o TPC-H com o tpchgen-cli (seed fixa) e devolve o sha256 de cada arquivo
  GET  /manifesto?sf=1               sha256 dos arquivos já gerados
  POST /frio {programa, sql, sf}     partida a frio: um processo NOVO por medição (E1, X3)
  POST /drop-caches                  esvazia o cache de páginas do sistema operacional (X5)
  POST /cluster {workers}            (spark) sobe um Spark standalone com N workers nesta máquina (E11)
  POST /matar {alvo}                 (E11) mata um executor do Spark ou o processo do DataFusion

Variáveis: MOTOR (datafusion|spark), DADOS (/dados), CONTROLE (/controle), PORTA (7000).
Só usa a biblioteca padrão do Python.
"""
import glob
import hashlib
import json
import os
import shlex
import signal
import subprocess
import sys
import threading
import time
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

MOTOR = os.environ.get("MOTOR", "datafusion")
DADOS = os.environ.get("DADOS", "/dados")
CONTROLE = os.environ.get("CONTROLE", "/controle")
AQUI = os.path.dirname(os.path.abspath(__file__))
PORTA_MOTOR = int(os.environ.get("MOTOR_PORTA", "7100"))
PAGINA = os.sysconf("SC_PAGE_SIZE")
TICKS = os.sysconf("SC_CLK_TCK")
TPCHGEN = os.environ.get("TPCHGEN", "tpchgen-cli")
DFCLI = os.environ.get("DATAFUSION_CLI", "datafusion-cli")


def spark_home():
    import importlib.util
    spec = importlib.util.find_spec("pyspark")
    return os.environ.get("SPARK_HOME") or (os.path.dirname(spec.origin) if spec else "")


# ============================================================================ processos

def _stat(pid):
    try:
        with open(f"/proc/{pid}/stat") as f:
            campos = f.read().rsplit(")", 1)[1].split()
        return {"ppid": int(campos[1]), "cpu": (int(campos[11]) + int(campos[12])) / TICKS,
                "rss": int(campos[21]) * PAGINA}
    except (FileNotFoundError, ProcessLookupError, IndexError):
        return None


def arvore(raiz):
    """PIDs do processo e de todos os descendentes (o Spark sobe uma JVM filha do Python)."""
    filhos = {}
    for d in os.listdir("/proc"):
        if d.isdigit() and (s := _stat(int(d))):
            filhos.setdefault(s["ppid"], []).append(int(d))
    out, fila = [], [raiz]
    while fila:
        p = fila.pop()
        out.append(p)
        fila.extend(filhos.get(p, []))
    return out


def medida(pids):
    """RSS total, CPU acumulada (s) e bytes lidos (rchar) de um conjunto de processos."""
    rss = cpu = lidos = 0
    for p in pids:
        if (s := _stat(p)):
            rss += s["rss"]
            cpu += s["cpu"]
        try:
            with open(f"/proc/{p}/io") as f:
                lidos += int(next(l for l in f if l.startswith("rchar")).split()[1])
        except Exception:
            pass
    return rss, cpu, lidos


def jvm_pid(pids):
    for p in pids:
        try:
            with open(f"/proc/{p}/comm") as f:
                if f.read().strip() == "java":
                    return p
        except Exception:
            pass
    return None


def jstat(pid):
    """Heap usada (bytes) e tempo total de GC (s) da JVM, pelo jstat do JDK."""
    try:
        r = subprocess.run(["jstat", "-gc", str(pid)], capture_output=True, text=True, timeout=5)
        cab, val = r.stdout.split("\n")[:2]
        d = dict(zip(cab.split(), val.split()))
        usado = sum(float(d.get(k, 0) or 0) for k in ("S0U", "S1U", "EU", "OU")) * 1024
        return usado, float(d.get("GCT", 0) or 0)
    except Exception:
        return None, None


class Motor:
    """O processo filho com a sessão do motor."""

    def __init__(self):
        self.proc = None
        self.cfg = self._cfg_salva()
        self.lock = threading.Lock()
        self.em_curso = {}           # id da consulta → pico de RSS observado
        self.rss = self.heap = self.gc_s = 0.0
        self.jvm = None
        self.reinicios = 0
        threading.Thread(target=self._amostra, daemon=True).start()

    def _cfg_salva(self):
        try:
            with open(os.path.join(CONTROLE, f"{MOTOR}.json")) as f:
                return json.load(f)
        except Exception:
            return {"variante": "df" if MOTOR == "datafusion" else "spark", "conf": padrao()}

    def sobe(self, cfg=None):
        with self.lock:
            if cfg is not None:
                self.cfg = cfg
                os.makedirs(CONTROLE, exist_ok=True)
                with open(os.path.join(CONTROLE, f"{MOTOR}.json"), "w") as f:
                    json.dump(cfg, f)
            self.para()
            env = dict(os.environ, MOTOR=MOTOR, MOTOR_CONF=json.dumps(self.cfg), MOTOR_PORTA=str(PORTA_MOTOR))
            log = open(f"/tmp/motor-{MOTOR}.log", "ab")
            t0 = time.time()
            self.proc = subprocess.Popen([sys.executable, os.path.join(AQUI, "motor.py")], env=env,
                                         stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
            while time.time() - t0 < 300:
                if self.proc.poll() is not None:
                    raise RuntimeError(f"o processo do motor terminou na partida (veja /tmp/motor-{MOTOR}.log): "
                                       + _cauda(f"/tmp/motor-{MOTOR}.log"))
                try:
                    info = _get(f"http://127.0.0.1:{PORTA_MOTOR}/info", 5)
                    self.jvm = None
                    self.reinicios += 1
                    return dict(info, segundos=round(time.time() - t0, 1))
                except Exception:
                    time.sleep(0.5)
            raise RuntimeError("o motor não respondeu em 300 s")

    def para(self):
        if self.proc and self.proc.poll() is None:
            try:
                os.killpg(self.proc.pid, signal.SIGTERM)
                self.proc.wait(20)
            except Exception:
                try:
                    os.killpg(self.proc.pid, signal.SIGKILL)
                except Exception:
                    pass
        self.proc = None

    def vivo(self):
        return self.proc is not None and self.proc.poll() is None

    def pids(self):
        return arvore(self.proc.pid) if self.vivo() else []

    def _amostra(self):
        while True:
            try:
                pids = self.pids()
                rss, _, _ = medida(pids)
                self.rss = rss
                for k in list(self.em_curso):
                    self.em_curso[k] = max(self.em_curso.get(k, 0), rss)
                if MOTOR == "spark" and pids:
                    self.jvm = self.jvm if self.jvm in pids else jvm_pid(pids)
                    if self.jvm:
                        h, g = jstat(self.jvm)
                        if h is not None:
                            self.heap, self.gc_s = h, g
            except Exception:
                pass
            time.sleep(0.2)


def padrao():
    """Configuração 'padrão' de cada motor, com os desvios ANUNCIADOS no README."""
    if MOTOR == "spark":
        # o spark.driver.memory padrão é 1 GB: com ele o Spark nem roda o SF10. Desvio anunciado: 12 GB.
        return {"spark.driver.memory": "12g"}
    return {}


def _get(url, timeout=30):
    with urllib.request.urlopen(url, timeout=timeout) as r:
        return json.load(r)


def _post(url, obj, timeout=3600):
    req = urllib.request.Request(url, json.dumps(obj).encode(), {"content-type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.load(r)


def _cauda(path, n=1500):
    try:
        with open(path, "rb") as f:
            f.seek(max(0, os.path.getsize(path) - n))
            return f.read().decode(errors="replace")
    except Exception:
        return ""


# ============================================================================ dados

def gerar(sf, formato="parquet", tabelas=None):
    destino = os.path.join(DADOS, "tpch", f"sf{sf}" + ("-csv" if formato == "csv" else ""))
    marca = os.path.join(destino, ".completo")
    if not os.path.exists(marca):
        os.makedirs(destino, exist_ok=True)
        cmd = [TPCHGEN, formato, "-s", str(sf), f"--output-dir={destino}"]
        if tabelas:
            cmd.append(f"--tables={tabelas}")
        t0 = time.time()
        r = subprocess.run(cmd, capture_output=True, text=True)
        if r.returncode != 0:
            raise RuntimeError(r.stderr[-1500:])
        with open(marca, "w") as f:
            f.write(json.dumps({"segundos": round(time.time() - t0, 1), "cmd": shlex.join(cmd)}))
    return manifesto(destino)


def manifesto(destino):
    cache = os.path.join(destino, ".sha256.json")
    if os.path.exists(cache):
        with open(cache) as f:
            return json.load(f)
    out = {}
    for p in sorted(glob.glob(os.path.join(destino, "*.*"))):
        h = hashlib.sha256()
        with open(p, "rb") as f:
            for bloco in iter(lambda: f.read(1 << 22), b""):
                h.update(bloco)
        out[os.path.basename(p)] = {"bytes": os.path.getsize(p), "sha256": h.hexdigest()}
    if os.path.exists(os.path.join(destino, ".completo")):
        with open(cache, "w") as f:
            json.dump(out, f)
    return out


DERIVADAS = {
    # mesma escrita (writer do DataFusion, mesmos row groups e compressão); só a ORDEM das linhas muda
    "lineitem_desord": "SELECT * FROM lineitem",
    "lineitem_ord": "SELECT * FROM lineitem ORDER BY l_shipdate, l_orderkey, l_linenumber",
}


def preparar(nome, sf):
    """Cria uma tabela derivada (E2) com o DataFusion, num processo à parte, e devolve o sha256."""
    if nome not in DERIVADAS:
        raise ValueError(f"tabela derivada desconhecida: {nome} (opções: {', '.join(DERIVADAS)})")
    pasta = os.path.join(DADOS, "tpch", f"sf{sf}")
    destino = os.path.join(pasta, f"{nome}.parquet")
    if not os.path.exists(destino):
        codigo = (
            "import sys; from datafusion import SessionContext, SessionConfig\n"
            "ctx = SessionContext(SessionConfig().with_target_partitions(2))\n"
            "ctx.register_parquet('lineitem', sys.argv[1])\n"
            "ctx.sql(sys.argv[2]).write_parquet(sys.argv[3] + '.tmp', compression='zstd', compression_level=1)\n"
        )
        r = subprocess.run([sys.executable, "-c", codigo, os.path.join(pasta, "lineitem.parquet"),
                            DERIVADAS[nome], destino], capture_output=True, text=True)
        if r.returncode != 0:
            raise RuntimeError(r.stderr[-1500:])
        tmp = destino + ".tmp"
        if os.path.isdir(tmp):  # o writer pode gravar uma pasta com um arquivo só
            arqs = glob.glob(os.path.join(tmp, "*.parquet"))
            os.replace(arqs[0], destino)
            os.rmdir(tmp) if not os.listdir(tmp) else None
        else:
            os.replace(tmp, destino)
        try:
            os.remove(os.path.join(pasta, ".sha256.json"))
        except FileNotFoundError:
            pass
    h = hashlib.sha256()
    with open(destino, "rb") as f:
        for bloco in iter(lambda: f.read(1 << 22), b""):
            h.update(bloco)
    return {"arquivo": destino, "bytes": os.path.getsize(destino), "sha256": h.hexdigest()}


def envia_s3(sf):
    """E8: envia o Parquet do SF pedido para s3://$BUCKET/tpch/sf<N>/ (as credenciais vêm do perfil da instância)."""
    import boto3
    bucket = os.environ.get("BUCKET")
    if not bucket:
        raise RuntimeError("sem BUCKET definido nesta máquina")
    kw = {"endpoint_url": os.environ["S3_ENDPOINT"]} if os.environ.get("S3_ENDPOINT") else {}
    s3 = boto3.client("s3", **kw)
    pasta = os.path.join(DADOS, "tpch", f"sf{sf}")
    enviados = []
    for t in ("customer", "lineitem", "nation", "orders", "part", "partsupp", "region", "supplier"):
        s3.upload_file(os.path.join(pasta, f"{t}.parquet"), bucket, f"tpch/sf{sf}/{t}.parquet")
        enviados.append(t)
    return {"bucket": bucket, "prefixo": f"tpch/sf{sf}/", "tabelas": enviados}


# ============================================================================ partida a frio

def frio(programa, sql, sf, reps):
    """Um processo novo do começo ao fim: partida + registro das tabelas + `reps` execuções."""
    pasta = os.path.join(DADOS, "tpch", f"sf{sf}")
    if programa == "datafusion-cli":
        ddl = "".join(f"CREATE EXTERNAL TABLE {t} STORED AS PARQUET LOCATION '{pasta}/{t}.parquet';\n"
                      for t in ("customer", "lineitem", "nation", "orders", "part", "partsupp", "region", "supplier"))
        script = f"/tmp/frio-{os.getpid()}.sql"
        with open(script, "w") as f:
            f.write(ddl + (sql.strip().rstrip(";") + ";\n") * reps)
        cmd = [DFCLI, "--format", "csv", "-f", script]
    elif programa in ("datafusion-python", "pyspark"):
        cmd = [sys.executable, os.path.join(AQUI, "frio.py"), programa, str(sf), str(reps)]
    elif programa == "spark-submit":
        cmd = [os.path.join(spark_home(), "bin", "spark-submit"), "--master", "local[*]", "--driver-memory", "12g",
               "--conf", "spark.ui.showConsoleProgress=false",
               os.path.join(AQUI, "frio.py"), "pyspark", str(sf), str(reps)]
    else:
        raise ValueError(f"programa desconhecido: {programa}")
    t0 = time.perf_counter()
    env = dict(os.environ, FRIO_SQL=sql)
    if programa == "spark-submit":
        env["MOTOR_SUBMIT"] = "1"
    r = subprocess.run(cmd, capture_output=True, text=True, env=env, timeout=900)
    total = (time.perf_counter() - t0) * 1000
    if r.returncode != 0:
        raise RuntimeError((r.stderr or r.stdout)[-1500:])
    out = {"total_ms": total}
    if programa == "datafusion-cli":
        # o datafusion-cli imprime "Elapsed X seconds." depois de cada comando
        tempos = [float(x) * 1000 for x in __import__("re").findall(r"Elapsed ([0-9.]+) seconds", r.stdout + r.stderr)]
        out["registro_ms"] = sum(tempos[:8])
        out["consultas_ms"] = tempos[8:]
    else:
        linha = [l for l in r.stdout.splitlines() if l.startswith("{")][-1]
        out.update(json.loads(linha))
    return out


# ============================================================================ E11: Spark standalone

CLUSTER = []


def cluster(workers):
    for p in CLUSTER:
        p.terminate()
    CLUSTER.clear()
    if workers <= 0:
        return {"cluster": "desligado"}
    classe = os.path.join(spark_home(), "bin", "spark-class")
    log = open("/tmp/spark-cluster.log", "ab")
    CLUSTER.append(subprocess.Popen([classe, "org.apache.spark.deploy.master.Master", "--host", "127.0.0.1",
                                     "--port", "7077", "--webui-port", "8090"], stdout=log, stderr=log,
                                    start_new_session=True))
    time.sleep(4)
    mem = os.environ.get("WORKER_MEMORIA", "6g")
    for i in range(workers):
        CLUSTER.append(subprocess.Popen([classe, "org.apache.spark.deploy.worker.Worker", "spark://127.0.0.1:7077",
                                         "--cores", "1", "--memory", mem, "--webui-port", str(8091 + i)],
                                        stdout=log, stderr=log, start_new_session=True))
    time.sleep(4)
    return {"cluster": f"spark://127.0.0.1:7077 com {workers} workers de 1 núcleo e {mem}"}


def matar(alvo):
    if alvo == "motor":
        pids = M.pids()
        for p in pids:
            try:
                os.kill(p, signal.SIGKILL)
            except Exception:
                pass
        return {"morto": "processo do motor", "pids": pids}
    if alvo == "executor":
        # o executor de um worker do Spark standalone é uma JVM CoarseGrainedExecutorBackend
        r = subprocess.run(["pgrep", "-f", "CoarseGrainedExecutorBackend"], capture_output=True, text=True)
        pids = [int(x) for x in r.stdout.split()]
        if not pids:
            raise RuntimeError("nenhum executor em execução (o cluster está ligado?)")
        os.kill(pids[0], signal.SIGKILL)
        return {"morto": "um executor do Spark", "pid": pids[0], "restantes": len(pids) - 1}
    raise ValueError("alvo: motor | executor")


# ============================================================================ HTTP

def metricas():
    linhas = [
        "# HELP bench_motor_rss_bytes Memória residente (RSS) do processo do motor e dos filhos",
        "# TYPE bench_motor_rss_bytes gauge",
        f'bench_motor_rss_bytes{{motor="{MOTOR}",variante="{M.cfg.get("variante")}"}} {M.rss}',
        "# TYPE bench_motor_consultas_em_curso gauge",
        f'bench_motor_consultas_em_curso{{motor="{MOTOR}"}} {len(M.em_curso)}',
        "# TYPE bench_motor_reinicios_total counter",
        f'bench_motor_reinicios_total{{motor="{MOTOR}"}} {M.reinicios}',
    ]
    if MOTOR == "spark":
        linhas += [
            "# HELP bench_jvm_heap_usada_bytes Heap usada pela JVM do Spark (jstat)",
            "# TYPE bench_jvm_heap_usada_bytes gauge",
            f'bench_jvm_heap_usada_bytes{{motor="{MOTOR}"}} {M.heap}',
            "# HELP bench_jvm_gc_segundos_total Tempo acumulado de coleta de lixo (jstat GCT)",
            "# TYPE bench_jvm_gc_segundos_total counter",
            f'bench_jvm_gc_segundos_total{{motor="{MOTOR}"}} {M.gc_s}',
        ]
    return "\n".join(linhas) + "\n"


class H(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True  # sem isso, cabeçalho e corpo em dois pacotes custam ~40 ms (ACK atrasado)

    def _json(self, code, obj):
        body = json.dumps(obj, default=str).encode()
        self.send_response(code)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        url = urllib.parse.urlparse(self.path)
        q = urllib.parse.parse_qs(url.query)
        try:
            if url.path == "/status":
                info = _get(f"http://127.0.0.1:{PORTA_MOTOR}/info", 10) if M.vivo() else {"motor": MOTOR, "erro": "parado"}
                return self._json(200, dict(info, rss_gb=M.rss / 2**30, cpus=os.cpu_count()))
            if url.path == "/metrics":
                body = metricas().encode()
                self.send_response(200)
                self.send_header("content-type", "text/plain; version=0.0.4")
                self.send_header("content-length", str(len(body)))
                self.end_headers()
                return self.wfile.write(body)
            if url.path == "/manifesto":
                sf = q.get("sf", ["1"])[0]
                fmt = q.get("formato", ["parquet"])[0]
                return self._json(200, manifesto(os.path.join(DADOS, "tpch", f"sf{sf}" + ("-csv" if fmt == "csv" else ""))))
            self._json(404, {"erro": "rota desconhecida"})
        except Exception as e:
            self._json(500, {"erro": str(e)})

    def do_POST(self):
        n = int(self.headers.get("content-length") or 0)
        req = json.loads(self.rfile.read(n) or b"{}")
        try:
            if self.path == "/sql":
                return self._json(200, self._sql(req))
            if self.path == "/reiniciar":
                conf = req.get("conf")
                cfg = None if conf is None else {"variante": req.get("variante", "padrao"), "conf": conf}
                return self._json(200, M.sobe(cfg))
            if self.path == "/gerar":
                return self._json(200, gerar(req.get("sf", 1), req.get("formato", "parquet"), req.get("tabelas")))
            if self.path == "/frio":
                return self._json(200, frio(req["programa"], req["sql"], req.get("sf", 1), int(req.get("reps", 1))))
            if self.path == "/drop-caches":
                t0 = time.time()
                os.sync()
                with open("/proc/sys/vm/drop_caches", "w") as f:
                    f.write("3\n")
                return self._json(200, {"segundos": round(time.time() - t0, 2)})
            if self.path == "/cluster" and MOTOR == "spark":
                return self._json(200, cluster(int(req.get("workers", 2))))
            if self.path == "/preparar":
                return self._json(200, preparar(req["nome"], req.get("sf", 1)))
            if self.path == "/s3":
                return self._json(200, envia_s3(req.get("sf", 1)))
            if self.path == "/matar":
                return self._json(200, matar(req.get("alvo", "motor")))
            self._json(404, {"erro": "rota desconhecida"})
        except Exception as e:
            self._json(500, {"erro": str(e)})

    def _sql(self, req):
        if not M.vivo():
            M.sobe()
        chave = object()
        pids = M.pids()
        _, cpu0, lidos0 = medida(pids)
        M.em_curso[chave] = M.rss
        gc0 = M.gc_s
        try:
            out = _post(f"http://127.0.0.1:{PORTA_MOTOR}/sql", req)
        except Exception as e:
            vivo = M.vivo()
            out = {"erro": f"o processo do motor caiu durante a consulta ({e})" if not vivo else str(e),
                   "motor_caiu": not vivo}
            if not vivo:
                out["log"] = _cauda(f"/tmp/motor-{MOTOR}.log", 800)
                M.proc = None
        pico = M.em_curso.pop(chave, 0)
        rss, cpu1, lidos1 = medida(pids)
        out["rss_pico_gb"] = max(pico, rss) / 2**30
        out["cpu_s"] = cpu1 - cpu0
        out["bytes_lidos"] = lidos1 - lidos0
        if MOTOR == "spark":
            out["heap_gb"] = M.heap / 2**30
            out.setdefault("gc_ms", (M.gc_s - gc0) * 1000)
        return out

    def log_message(self, fmt, *a):
        pass


if __name__ == "__main__":
    os.makedirs(CONTROLE, exist_ok=True)
    M = Motor()
    try:
        print(json.dumps(M.sobe()), flush=True)
    except Exception as e:  # sobe mesmo assim: o hub pode reiniciar com outra configuração
        print(f"falha na partida do motor: {e}", flush=True)
    ThreadingHTTPServer(("0.0.0.0", int(os.environ.get("PORTA", "7000"))), H).serve_forever()
