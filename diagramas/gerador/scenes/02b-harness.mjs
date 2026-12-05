import { DF, SP, NOTE, GRAY, WHITE, HUB, OK, box, arr, text, frame } from "../lib.mjs";

const els = [text(20, 10, "O harness: o hub manda SQL, cada máquina mantém uma sessão viva", 32)];

els.push(...frame(20, 70, 430, 520, "hub", HUB));
els.push(box("run", 50, 120, 370, 90, "bench run eXX\nmede e2e_ms (ponta a ponta)", HUB, { fontSize: 16 }));
els.push(box("chk", 50, 350, 370, 80, "bench gen · bench check\nmesmos bytes, mesmas respostas", OK, { fontSize: 16 }));
els.push(box("csv", 50, 240, 370, 80, "results/eXX-*.csv", NOTE, { fontSize: 16 }));
els.push(box("graf", 50, 460, 370, 90, "Prometheus + Grafana\nRecursos · JVM × Rust", WHITE, { fontSize: 16 }));
els.push(arr(235, 210, 235, 240, NOTE, { start: { id: "run" }, end: { id: "csv" } }));

els.push(...frame(540, 70, 900, 240, "máquina do DataFusion", DF));
els.push(box("agd", 580, 120, 360, 160, "agente (porta 7000)\nRSS de pico, CPU e bytes lidos\ndo processo (/proc)\n/metrics para o Prometheus", DF, { fontSize: 15 }));
els.push(box("mdf", 1020, 120, 380, 160, "processo do motor\nSessionContext vivo\nmede exec_ms por dentro\n(executa e descarta o resultado)", WHITE, { fontSize: 15 }));
els.push(arr(940, 200, 1020, 200, DF, { start: { id: "agd" }, end: { id: "mdf" } }));

els.push(...frame(540, 350, 900, 240, "máquina do Spark", SP));
els.push(box("ags", 580, 400, 360, 160, "agente (porta 7000)\nRSS, CPU, bytes lidos\n+ heap e GC da JVM (MXBeans)\n/metrics para o Prometheus", SP, { fontSize: 15 }));
els.push(box("msp", 1020, 400, 380, 160, "processo do motor\nSparkSession viva (com ou sem Comet)\nmede exec_ms por dentro\n(write.format(\"noop\"))", WHITE, { fontSize: 15 }));
els.push(arr(940, 480, 1020, 480, SP, { start: { id: "ags" }, end: { id: "msp" } }));

els.push(arr(420, 150, 580, 180, DF, { start: { id: "run" }, end: { id: "agd" } }));
els.push(arr(420, 180, 580, 450, SP, { start: { id: "run" }, end: { id: "ags" } }));
els.push(text(960, 50, "o hub envia POST /sql {sql, sf, modo}", 15, HUB.s));
els.push(arr(580, 260, 420, 500, GRAY, { strokeStyle: "dashed", start: { id: "agd" }, end: { id: "graf" } }));
els.push(arr(580, 540, 420, 520, GRAY, { strokeStyle: "dashed", start: { id: "ags" }, end: { id: "graf" } }));

els.push(box(null, 20, 620, 1420, 70,
  "Trocar de variante (spark → comet, df → df-ajustado) é reiniciar o processo do motor com outra configuração. O E1 é a exceção:\n" +
  "cada medição sobe um processo NOVO (datafusion-cli, datafusion-python, pyspark, spark-submit) para medir a partida a frio.",
  NOTE, { fontSize: 15, strokeWidth: 1 }));
export default els;
