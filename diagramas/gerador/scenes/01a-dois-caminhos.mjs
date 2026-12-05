import { DF, SP, NOTE, WHITE, GRAY, box, arr, text, frame } from "../lib.mjs";

const els = [text(20, 10, "A mesma SQL, dois caminhos até o resultado", 32)];
els.push(box("sql", 20, 230, 170, 90, "SQL\n(o mesmo texto)", WHITE));

// Spark
els.push(...frame(230, 70, 1230, 230, "Apache Spark (Scala, na JVM)", SP));
const S = [["Catalyst\nplano lógico", 260], ["regras + CBO\n(estatísticas)", 480], ["plano físico\n(join, shuffle)", 700],
           ["whole-stage codegen\nJava gerado + JIT", 920], ["tarefas nos executores\nlinha a linha (UnsafeRow)", 1170]];
S.forEach(([t, x], i) => {
  els.push(box(`s${i}`, x, 120, i === 4 ? 260 : 190, 80, t, SP, { fontSize: 16 }));
  if (i) els.push(arr(S[i - 1][1] + 190, 160, x, 160, SP, { start: { id: `s${i - 1}` }, end: { id: `s${i}` } }));
});
els.push(arr(1300, 200, 795, 200, SP, { strokeStyle: "dashed", via: [[1300, 260], [795, 260]], start: { id: "s4" }, end: { id: "s2" } }));
els.push(text(870, 266, "AQE: replaneja no meio da execução, com o tamanho real de cada estágio", 15, SP.s));

// DataFusion
els.push(...frame(230, 340, 1230, 230, "Apache DataFusion (Rust, biblioteca)", DF));
const D = [["parser\nplano lógico", 260], ["regras + estatísticas\ndo Parquet", 480], ["plano físico\n(ExecutionPlan)", 700],
           ["operadores vetorizados\n(SIMD, sem GC)", 920], ["streams de RecordBatch\n8.192 linhas, colunas Arrow", 1170]];
D.forEach(([t, x], i) => {
  els.push(box(`d${i}`, x, 390, i === 4 ? 260 : 190, 80, t, DF, { fontSize: 16 }));
  if (i) els.push(arr(D[i - 1][1] + 190, 430, x, 430, DF, { start: { id: `d${i - 1}` }, end: { id: `d${i}` } }));
});
els.push(text(500, 500, "filtros dinâmicos: o lado de construção de um join gera um filtro para a varredura do outro lado", 15, DF.s));

els.push(arr(190, 260, 260, 160, SP, { start: { id: "sql" }, end: { id: "s0" } }));
els.push(arr(190, 290, 260, 430, DF, { start: { id: "sql" }, end: { id: "d0" } }));

els.push(box(null, 20, 610, 1440, 70,
  "Os dois seguem o mesmo trajeto. A diferença está na execução: o Spark funde operadores em código Java compilado pelo JIT e processa linhas;\n" +
  "o DataFusion processa colunas em lotes, com código já compilado. O plano do DataFusion é decidido antes de começar; o do Spark pode mudar no caminho.",
  NOTE, { fontSize: 15, strokeWidth: 1 }));
export default els;
