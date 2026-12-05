# Caderno de previsões

Preencha **antes** de rodar cada experimento (coluna "meu palpite") e **depois** (colunas "medido" e "por quê"). Errar o palpite faz parte do método.

## A pergunta (seção 0)

> *"Para um projeto analítico novo, o Spark virou herança: o DataFusion responde o mesmo SQL, sem JVM e sem cluster, e mais rápido. Escolher Spark hoje é escolher por hábito."*

**Minha resposta hoje (três linhas):**

-
-
-

## Palpites e medições

| # | Pergunta | Meu palpite (quem vence? por quanto?) | Medido | Por quê (qual peça da arquitetura?) |
|---|---|---|---|---|
| E0 | Quanto do tempo medido é do harness (HTTP, hub → agente → motor)? | | | |
| E1 | Do processo novo até o resultado: quanto custa ligar cada motor? A 1ª execução é mais lenta que a 5ª? | | | |
| E2 | Q6 e Q1: filtro na leitura (pushdown) ajuda? E dado ordenado? | | | |
| E3 | 4 grupos × 15 milhões de grupos: quem sofre mais com muitos grupos? | | | |
| E4 | Joins (Q3, Q5, Q9, Q18) e um join com estimativa errada: o AQE faz diferença? | | | |
| E5 | TPC-H completo: média geométrica de cada variante. Onde fica o Comet? | | | |
| E6 | Só 2 GB de memória: quem termina, quem despeja em disco, quem morre? | | | |
| E7 | Consultas curtas com 1, 4 e 16 usuários: p99 e vazão | | | |
| E8 | Parquet local × CSV × Parquet no S3 | | | |
| E9 | UDF em Python: quantas vezes mais lenta que a função nativa? | | | |
| E10 | `1/0`, overflow, NaN, fim do mês: os motores respondem igual? | | | |
| E11 | Um executor morre no meio da consulta: o que acontece em cada motor? | | | |

## Matriz de decisão (fechamento)

Para cada critério, anote o experimento que deu a evidência, o seu número e para que lado ele aponta.

| Critério | Experimento | Meu número | Aponta para |
|---|---|---|---|
| Partida e latência de consultas curtas | E1, E7 | | |
| Varredura e filtro | E2 | | |
| Lote numa máquina só (TPC-H) | E5 | | |
| Otimizador e joins | E4 | | |
| Dados maiores que a memória | E6 | | |
| Formatos e armazenamento de objetos | E8 | | |
| Python (UDFs) | E9 | | |
| Compatibilidade de SQL | E10, `bench check` | | |
| Escala horizontal e tolerância a falhas | E11 | | |
| Embutir o motor numa aplicação | Parte I (1.6) | | |
| Custo de operação (memória, ajustes, pessoas) | E3, E6, Grafana | | |

## A pergunta, de novo

**Minha resposta agora (três linhas, citando números):**

-
-
-
