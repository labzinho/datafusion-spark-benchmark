import { DF, SP, NOTE, GRAY, WHITE, HUB, box, arr, text, frame } from "../lib.mjs";

const els = [text(20, 10, "Topologia: três r5.large na mesma subnet (us-east-1)", 32)];
els.push(box("aluno", 20, 120, 200, 90, "navegador do aluno", WHITE));
els.push(box("cs", 20, 300, 200, 90, "AWS CloudShell\nlaunch-lab.sh", GRAY, { fontSize: 16 }));

els.push(...frame(280, 70, 1220, 560, "VPC padrão · Security Group lab-dfspark-sg (tráfego livre entre as três)", GRAY));
els.push(box("hub", 320, 130, 380, 220,
  "lab-bench-hub\n\ncode-server :8080\nGrafana :3000\nPrometheus\nharness bench", HUB, { fontSize: 17 }));
els.push(box("df", 1000, 120, 460, 220,
  "lab-bench-datafusion\n\nagente :7000\n└ processo do motor: SessionContext\nnode_exporter :9100\n/dados: TPC-H SF1 e SF10", DF, { fontSize: 16 }));
els.push(box("sp", 1000, 380, 460, 220,
  "lab-bench-spark\n\nagente :7000\n└ processo do motor: SparkSession (+ Comet)\nnode_exporter :9100\n/dados: TPC-H SF1 e SF10", SP, { fontSize: 16 }));
els.push(arr(700, 210, 1000, 210, DF, { start: { id: "hub" }, end: { id: "df" } }));
els.push(arr(700, 290, 1000, 470, SP, { start: { id: "hub" }, end: { id: "sp" } }));
els.push(text(740, 170, "SQL por HTTP (JSON)\n+ métricas (Prometheus)", 15, HUB.s));

els.push(box("s3", 320, 450, 380, 120, "bucket S3 da sessão\n(E8: Parquet no S3)", GRAY, { fontSize: 17, strokeStyle: "dashed" }));
els.push(arr(1000, 520, 700, 520, GRAY, { strokeStyle: "dashed", start: { id: "sp" }, end: { id: "s3" } }));
els.push(arr(1100, 340, 700, 480, GRAY, { strokeStyle: "dashed", start: { id: "df" }, end: { id: "s3" } }));

els.push(arr(220, 165, 320, 200, WHITE, { start: { id: "aluno" }, end: { id: "hub" } }));
els.push(arr(220, 345, 320, 300, GRAY, { strokeStyle: "dashed", start: { id: "cs" }, end: { id: "hub" } }));

els.push(box(null, 20, 660, 1480, 70,
  "Cada motor tem uma máquina inteira: 2 vCPU e 16 GB, mesmo disco gp3. Os dados são gerados em cada máquina pelo tpchgen-cli (mesma versão)\n" +
  "e conferidos por sha256: os dois motores leem os mesmos bytes, do disco local. Custo: cerca de US$ 0,38/h pelas três.",
  NOTE, { fontSize: 15, strokeWidth: 1 }));
export default els;
