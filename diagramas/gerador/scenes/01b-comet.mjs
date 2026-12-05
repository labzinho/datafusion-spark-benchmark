import { DF, SP, CO, NOTE, WHITE, box, arr, text, frame } from "../lib.mjs";

const els = [text(20, 10, "O Comet: o motor do DataFusion dentro do Spark", 32)];

els.push(...frame(20, 70, 560, 560, "Plano físico do Spark (sem Comet)", SP));
const ops = ["FileScan parquet", "Filter", "HashAggregate (parcial)", "Exchange (shuffle)", "HashAggregate (final)", "Python UDF"];
ops.forEach((t, i) => {
  els.push(box(`a${i}`, 90, 540 - i * 85, 420, 60, t, SP, { fontSize: 17 }));
  if (i) els.push(arr(300, 540 - (i - 1) * 85, 300, 600 - i * 85, SP, { start: { id: `a${i - 1}` }, end: { id: `a${i}` } }));
});

els.push(...frame(700, 70, 790, 560, "O mesmo plano com o Comet", CO));
const novo = [["CometScan parquet", CO], ["CometFilter", CO], ["CometHashAggregate", CO], ["CometExchange", CO],
              ["CometHashAggregate", CO], ["Python UDF (fallback: volta para o Spark)", SP]];
novo.forEach(([t, c], i) => {
  els.push(box(`b${i}`, 770, 540 - i * 85, 500, 60, t, c, { fontSize: 17 }));
  if (i) els.push(arr(1020, 540 - (i - 1) * 85, 1020, 600 - i * 85, c, { start: { id: `b${i - 1}` }, end: { id: `b${i}` } }));
});
els.push(text(1290, 180, "CometColumnarToRow:\nlotes Arrow → linhas", 14, CO.s));

els.push(arr(580, 350, 700, 350, CO, { strokeWidth: 3 }));
els.push(text(590, 300, "o plugin troca\nos operadores", 15, CO.s));

els.push(box(null, 20, 660, 1470, 90,
  "Os operadores Comet executam código nativo (Rust, DataFusion) dentro do processo da JVM, via JNI, e trocam dados com a JVM em formato Arrow.\n" +
  "O Spark continua sendo a plataforma: planejamento (Catalyst e AQE), agendamento de tarefas, shuffle entre máquinas e reexecução em caso de falha.\n" +
  "Onde o Comet não sabe executar um operador (aqui, a UDF Python), aquele trecho volta para o Spark: bench explain comet qNN --analyze mostra onde.",
  NOTE, { fontSize: 15, strokeWidth: 1 }));
export default els;
