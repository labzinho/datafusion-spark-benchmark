import { DF, SP, NOTE, BAD, OK, GRAY, WHITE, box, arr, text, frame } from "../lib.mjs";

const els = [text(20, 10, "Escala e falhas: plataforma distribuída × biblioteca num processo", 32)];

els.push(...frame(20, 70, 700, 460, "Spark: driver + executores", SP));
els.push(box("drv", 220, 120, 300, 80, "driver\nplano, agendador, linhagem", SP, { fontSize: 16 }));
els.push(box("e1", 60, 300, 280, 120, "executor 1\ntarefas 1, 3, 5", SP, { fontSize: 16 }));
els.push(box("e2", 400, 300, 280, 120, "executor 2\ntarefas 2, 4, 6", BAD, { fontSize: 16, strokeStyle: "dashed" }));
els.push(arr(330, 200, 200, 300, SP, { start: { id: "drv" }, end: { id: "e1" } }));
els.push(arr(410, 200, 540, 300, SP, { start: { id: "drv" }, end: { id: "e2" } }));
els.push(text(470, 430, "morreu no meio da consulta", 15, BAD.s));
els.push(arr(400, 360, 340, 360, OK, { strokeStyle: "dashed" }));
els.push(text(60, 440, "o driver reexecuta as tarefas 2, 4 e 6 no executor 1\na partir da linhagem: a consulta só demora mais", 15, OK.s));

els.push(...frame(780, 70, 640, 460, "DataFusion: um processo, vários núcleos", DF));
els.push(box("proc", 840, 130, 520, 290, null, DF));
els.push(text(860, 145, "processo da aplicação (SessionContext)", 17, DF.s));
[0, 1, 2, 3].forEach((i) => els.push(box(null, 870 + i * 120, 220, 100, 80, `partição\n${i + 1}`, WHITE, { fontSize: 15 })));
els.push(text(870, 320, "uma thread do Tokio por núcleo,\nrepartição em memória (sem shuffle em disco)", 15, DF.s));
els.push(text(840, 440, "se o processo morre, a consulta se perde:\nquem embutiu o motor decide tentar de novo", 15, BAD.s));

els.push(box(null, 20, 560, 1400, 70,
  "Para distribuir o DataFusion existe o Ballista (bem menos maduro que o Spark). O Comet herda a distribuição e a tolerância a falhas do Spark.\n" +
  "Numa máquina só isso parece detalhe; num job de horas em centenas de máquinas, é a diferença entre atrasar e recomeçar (E11).",
  NOTE, { fontSize: 15, strokeWidth: 1 }));
export default els;
