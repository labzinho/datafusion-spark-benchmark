# Apache DataFusion × Apache Spark: benchmark e caso de uso
Author: Prof. Barbosa<br>
Contact: infobarbosa@gmail.com<br>
Github: [infobarbosa](https://github.com/infobarbosa)

> **Em construção.** O harness, os experimentos E0 a E11 e o ambiente (AWS e local) estão implementados e foram testados com o TPC-H SF1. **Falta o ensaio de ponta a ponta nas três EC2:** até lá, os blocos "Output esperado" estão vazios e o texto de "O que observar" é o que esperamos ver, a confirmar com os números do ensaio.
>
> **Planeje a aula pelo relógio:** a rodada de referência do E5 (TPC-H completo, 5 variantes) roda sozinha no SF10 logo depois do boot e leva de 2 a 3 h nas `r5.large` (o Spark é lento no SF10 com 2 vCPU). Os outros experimentos rodam ao vivo no SF1. Suba o ambiente **antes** da aula, ou leia o E5 numa aula seguinte.

## Objetivo
Comparar, **nas mesmas condições e com os mesmos bytes**, o [Apache DataFusion](https://datafusion.apache.org) e o [Apache Spark](https://spark.apache.org), e descobrir com os próprios números **em que eixos cada um é a melhor escolha**.

O laboratório parte de uma afirmação que aparece em toda turma:

> *"Para um projeto analítico novo, o Spark virou herança: o DataFusion responde o mesmo SQL, sem JVM e sem cluster, e mais rápido. Escolher Spark hoje é escolher por hábito."*

A resposta esperada não é um "depende" vago. Ao final você terá:
1. Medido **quanto custa ligar** cada motor e por que a JVM precisa de aquecimento;
2. Comparado o **TPC-H completo** numa máquina só, consulta a consulta, com média geométrica;
3. Visto uma **"boa prática" de configuração** sair pela culatra, e um ajuste de fábrica do Spark fazer diferença;
4. Colocado o **motor do DataFusion dentro do Spark** (Apache DataFusion Comet) e separado o que é motor de execução do que é plataforma distribuída;
5. Apertado a memória até um dos motores **despejar em disco ou morrer**, e matado um executor no meio de uma consulta;
6. Conduzido um benchmark honesto: mesmos arquivos (conferidos por sha256), mesmas respostas (conferidas pelo `bench check`), aquecimento, repetições e configurações publicadas;
7. Montado uma **matriz de decisão** com evidências e defendido uma escolha num estudo de caso.

### Como este laboratório funciona
Cada experimento segue o mesmo roteiro: **pergunta → seu palpite → comando → o que observar → por quê**. Antes de rodar o comando, **anote o seu palpite** em [`caderno/previsoes.md`](caderno/previsoes.md). Errar o palpite é parte do método: é ali que a arquitetura de cada motor se revela.

| Bloco | Duração |
|---|---|
| A pergunta + disparar o `launch-lab.sh` (as máquinas sobem enquanto você lê a Parte I) | 10 min |
| Parte I: conceitos | 50 min |
| Acesso ao hub, `bench ping`, `bench check`, E0 | 10 min |
| E1 a E11 | ~2 h |
| Matriz de decisão + estudo de caso | 25 min |

---

## 0. A pergunta

Antes de qualquer coisa, abra [`caderno/previsoes.md`](caderno/previsoes.md) e responda, em três linhas, à afirmação do início **como você responderia hoje**. Você vai voltar a ela no final.

Agora já pode disparar o ambiente (seção [Ambiente](#ambiente), passos 1 e 2): as três máquinas levam alguns minutos para subir e gerar os dados, e esse tempo é aproveitado na Parte I.

---

# Parte I: conceitos

## 1.1. Dois motores, o mesmo caminho

Os dois motores fazem o mesmo trajeto com uma consulta SQL:

```
SQL → parser → plano lógico → otimizador (regras + estatísticas) → plano físico → execução → resultado
```

- O **Spark** é uma **plataforma de processamento distribuído** escrita em Scala, que roda na JVM. O Spark SQL usa o otimizador **Catalyst**, gera código Java em tempo de execução (*whole-stage codegen*) e distribui o trabalho em **tarefas** entre **executores**. Em `local[*]`, o driver e o executor são o mesmo processo.
- O **DataFusion** é uma **biblioteca** de motor de consulta escrita em Rust, que usa o [Apache Arrow](https://arrow.apache.org) como formato em memória. Não é um servidor nem um cluster: você o embute numa aplicação (Rust, Python, Java via JNI) e ele usa todos os núcleos de **uma** máquina. Neste lab ele aparece por três portas: `datafusion-cli` (Rust puro), `datafusion-python` e o **Comet**.

> **"Motor" e "plataforma" não são a mesma coisa.** O Spark é as duas coisas ao mesmo tempo (motor de execução + agendador distribuído + tolerância a falhas + ecossistema). O DataFusion é só o motor. O **Apache DataFusion Comet** junta os dois: mantém o Spark como plataforma e troca os operadores de execução pelos do DataFusion.

## 1.2. Modelo de execução

| | Spark (JVM) | DataFusion (Rust) |
|---|---|---|
| Unidade de trabalho | linha (`UnsafeRow`, formato binário próprio) | lote colunar (`RecordBatch` do Arrow, 8.192 linhas por padrão) |
| Como fica rápido | *whole-stage codegen*: funde operadores num método Java gerado, compilado pelo JIT | execução **vetorizada**: cada operador processa colunas inteiras em laços que o compilador transforma em SIMD |
| Fluxo | estágios separados por *shuffle*; tarefas por partição | *streams* assíncronos (pull) sobre o runtime Tokio; repartição em memória |
| Memória | heap da JVM + off-heap, com coleta de lixo (GC) | alocação explícita, sem GC |
| Aquecimento | o JIT só otimiza depois de algumas execuções | código já compilado (AOT) |

O **Comet** intercepta o plano físico do Spark e substitui cada operador que ele sabe executar (varredura de Parquet, filtro, projeção, agregação, join, ordenação, *shuffle*) por um equivalente nativo do DataFusion, passando os dados entre a JVM e o Rust em formato Arrow (Arrow C Data Interface, via JNI). Quando encontra algo que não suporta, **volta para o Spark** naquele trecho (*fallback*) e o plano mistura os dois mundos.

## 1.3. Otimizador

- **Spark:** o Catalyst aplica regras (empurrar filtros e projeções, eliminar subconsultas, reordenar joins) e, com estatísticas, escolhe a estratégia de join. O **AQE** (*Adaptive Query Execution*, ligado por padrão desde o Spark 3.2) **replaneja no meio da execução**, com o tamanho real de cada estágio: junta partições pequenas, troca um *sort-merge join* por *broadcast* e divide partições desbalanceadas.
- **DataFusion:** dezenas de regras no plano lógico e no físico, estatísticas lidas do próprio Parquet (contagem de linhas, mínimos e máximos), escolha do lado menor do *hash join* e **filtros dinâmicos**: o lado de construção de um join ou um `TopK` geram, durante a execução, um filtro que é empurrado para a varredura do outro lado. O plano físico, porém, é decidido **antes** de começar.

## 1.4. Memória e spill

- **Spark:** a memória unificada (execução + armazenamento) vive no heap da JVM (ou fora dele, com `spark.memory.offHeap.enabled`). Quando falta, os operadores **despejam em disco** (*spill*); o GC disputa CPU com a consulta. Em modo local, o padrão de `spark.driver.memory` é **1 GB**.
- **DataFusion:** por padrão **não há limite**: ele usa a memória que precisar, e se faltar o processo morre (OOM). Com um `MemoryPool` configurado (ex.: `FairSpillPool` de 2 GB), os operadores que sabem fazer spill (ordenação, agregação, alguns joins) despejam em disco; os que não sabem devolvem erro.

## 1.5. Escala e falhas

O **Spark** distribui tarefas entre executores e, se um executor morre, **reexecuta as tarefas perdidas** a partir da linhagem (o plano que produziu cada partição). O **DataFusion** é um processo só: se o processo morre, a consulta se perde e quem a embutiu decide o que fazer. Para distribuir o DataFusion existe o subprojeto [Ballista](https://datafusion.apache.org/ballista/), bem menos maduro que o Spark. O **Comet** herda a distribuição e a tolerância a falhas do Spark.

## 1.6. Ecossistema

| | Spark | DataFusion |
|---|---|---|
| Para que nasceu | plataforma de processamento distribuído | biblioteca para **construir** sistemas de dados |
| APIs | SQL, DataFrame (Python, Scala, Java, R), Structured Streaming, MLlib | SQL e DataFrame (Rust, Python), extensível por traits (fontes, funções, regras, operadores) |
| Formatos de tabela | Delta Lake, Apache Iceberg, Apache Hudi | Parquet, CSV, JSON, Avro, Arrow; Iceberg e Delta via projetos à parte |
| Onde aparece | clusters gerenciados (Databricks, EMR, Dataproc), jobs PySpark | dentro de outros produtos: bancos (GreptimeDB, LanceDB), motores de streaming (Arroyo), o próprio Comet |

## 1.7. Como fazer um benchmark honesto

- **Os mesmos bytes.** Cada máquina gera o TPC-H com o mesmo `tpchgen-cli`, a mesma versão e a mesma seed, e o hub confere o **sha256** de cada arquivo nas duas máquinas.
- **As mesmas respostas.** O `bench check` roda as 22 consultas nas variantes e compara os resultados. Consulta divergente não entra na comparação de tempo.
- **O harness não pode ser o gargalo.** Os motores são bibliotecas: cada máquina tem um **agente** que mantém uma sessão viva. O tempo `exec_ms` é medido **dentro** do processo do motor; o `e2e_ms`, no hub. O E0 mede a diferença.
- **Não meça a serialização.** Resultados grandes são executados até o fim e descartados no próprio motor (no Spark, `write.format("noop")`; no DataFusion, consumindo o *stream*), sem virar linhas Python.
- **Aqueça a JVM, repita e relate a mediana** de cada consulta e a **média geométrica** do conjunto, nunca só a soma.
- **Declare a escala e o cache:** os experimentos ao vivo usam o SF1 (0,35 GB) e a rodada do E5, o SF10 (3,9 GB); nos dois casos os arquivos cabem no cache de páginas do sistema operacional, e o X5 mede o cache frio.
- **Configuração de fábrica, desvios anunciados.** Cada desvio do padrão aparece no `bench variantes`.
- **Desconfie do benchmark do próprio projeto:** o conjunto de consultas, o hardware e a configuração escolhem o vencedor antes da primeira medição.

## 1.8. Seus palpites

Abra [`caderno/previsoes.md`](caderno/previsoes.md) e preencha a coluna **"meu palpite"** de E0 a E11: *quem vence? por quanto? por quê (qual peça da arquitetura)?*

---

# Parte II: prática

## Ambiente

Este laboratório usa **três instâncias EC2 `r5.large`** (2 vCPU, 16 GB, sem *burst* de CPU), provisionadas pelo **AWS CloudShell**, e um **bucket S3** da sessão. É o maior tamanho que o AWS Academy (Learner Lab) permite:

| Instância | O que roda |
|---|---|
| `lab-bench-datafusion-<data-hora>` | agente + processo do DataFusion 55 (`datafusion-python` e `datafusion-cli`) + `node_exporter` |
| `lab-bench-spark-<data-hora>` | agente + processo do Spark 4.2 (PySpark, `local[*]`; standalone no E11) com o Comet 1.2 + `node_exporter` |
| `lab-bench-hub-<data-hora>` | code-server, o harness `bench`, Prometheus e Grafana |

Você só abre o **hub**. Cada motor tem uma máquina inteira para si: a CPU e a memória que você vê no Grafana são dele.

> **ATENÇÃO:**
> 1. **Região:** use sempre **Norte da Virgínia (`us-east-1`)**.
> 2. **Custos:** as três instâncias custam cerca de **US$ 0,38/h** juntas (cerca de US$ 1,50 numa aula de 4 h). Ao encerrar, **pare as três** e apague o bucket (`aws s3 rb s3://<bucket> --force`).
> 3. **Não recrie as máquinas para continuar o trabalho:** cada execução do `launch-lab.sh` cria **três instâncias novas e vazias**. Se elas já existirem, siga [Retomando o laboratório](#retomando-o-laboratório).

### Passo 1: Abrir o AWS CloudShell
1. Faça login no Console da AWS pelo painel do AWS Academy.
2. Confirme a região **N. Virginia (`us-east-1`)** no canto superior direito.
3. Clique no ícone do **AWS CloudShell** (`>_`) ao lado da barra de pesquisa e aguarde o terminal carregar.

### Passo 2: Executar o script de provisionamento
```
curl -sS https://raw.githubusercontent.com/labzinho/datafusion-spark-benchmark/main/launch-lab.sh | bash
```

O script:
- Descobre a VPC padrão e uma subnet que oferece `r5.large`.
- Cria o Security Group `lab-dfspark-sg`, que libera `8080` (IDE), `3000` (Grafana) e `22` (SSH) para a internet e **todo o tráfego entre as três instâncias**.
- Cria o bucket S3 da sessão (usado no E8).
- Cria **primeiro** as máquinas dos motores, lê os IPs privados delas e então cria o hub, já apontando para as duas.
- Assim que os motores respondem, o hub **gera o TPC-H SF1 e SF10 nas duas máquinas** (e confere os sha256), roda o `bench check` e começa, em segundo plano, a **rodada de referência do E5**.
- Exibe o IP público do hub e os links de acesso.

### Passo 3: Acessar a IDE
1. Abra `http://<IP-PUBLICO-DO-HUB>:8080`. Se a página não responder, **aguarde de 3 a 5 minutos** e atualize.
2. Abra um terminal: menu (três linhas) > **Terminal** > **New Terminal**.
3. Abra também o Grafana em `http://<IP-PUBLICO-DO-HUB>:3000` (usuário `admin`, senha `admin`) e deixe dois dashboards abertos em abas: **Recursos** (CPU, memória e disco das duas máquinas lado a lado) e **JVM × Rust** (RSS do processo de cada motor, heap e coleta de lixo do Spark).

Verifique se o hub enxerga os dois motores:
```sh
# A.1
bench ping

```

Output esperado:
```
(será preenchido com o ensaio nas EC2)
```

### Retomando o laboratório
Se a sessão do AWS Academy expirar, as instâncias serão paradas. **Não execute o `launch-lab.sh` novamente.**
1. No Console AWS (`us-east-1`), acesse **EC2** > **Instances**.
2. Selecione as **três** instâncias `lab-bench-*-<data e hora>` (as mais recentes) e clique em **Instance state** > **Start instance**.
3. Aguarde o status **Running** e copie o novo **Public IPv4 address** do **hub** (só o IP público muda).
4. Acesse `http://<NOVO_IP_PUBLICO_DO_HUB>:8080`. Os dados gerados e os resultados são preservados.

### Convenções
- Cada bloco de comando tem um rótulo na primeira linha, como `# E2.1` (experimento E2, primeiro bloco). O bloco sem rótulo logo depois mostra a saída esperada.
- As saídas esperadas vêm de uma execução de referência nesta mesma topologia. **Os seus números vão variar**; o que deve se repetir é a **ordem de grandeza** e **quem vence**.
- Todo `bench run` imprime uma tabela e grava um CSV em `/home/coder/bench/results/`. Colunas: `exec_ms` (tempo dentro do motor, mediana das repetições), `e2e_ms` (do hub), `cpu_pct` (quantos dos núcleos da máquina o processo usou, em média), `rss_pico_gb` (pico de memória residente do processo do motor), `gc_ms` (coleta de lixo da JVM), `mb_lidos` (bytes lidos pelo processo, do disco ou do cache).

---

## 2. O harness e os dados

O `bench` é um programa em Python que está em [`bench/`](bench/). Ele nunca roda motor no hub: manda SQL por HTTP para o **agente** de cada máquina ([`ambiente/motor/agente.py`](ambiente/motor/agente.py)), que mantém um processo com **uma sessão viva** ([`ambiente/motor/motor.py`](ambiente/motor/motor.py)): um `SessionContext` do DataFusion ou uma `SparkSession`. Trocar de variante (ex.: de `spark` para `comet`) é **reiniciar esse processo** com outra configuração. Vale abrir o código de um experimento antes de rodá-lo: ele é curto de propósito.

| Comando | O que faz |
|---|---|
| `bench ping` | versão e variante de cada máquina |
| `bench gen --sf 10` | gera o TPC-H nas duas máquinas e confere os sha256 |
| `bench check --sf 1` | as 22 consultas devolvem a mesma resposta nas variantes? |
| `bench variantes` | lista as variantes e o que cada uma muda |
| `bench run eXX` | roda um experimento, imprime a tabela e grava `results/eXX-*.csv` |
| `bench sql <variante> "SELECT ..."` | roda uma consulta e imprime o resultado (`q06` = TPC-H Q6) |
| `bench explain <variante> q03 [--analyze]` | plano da consulta (`--analyze`: executa e mostra o plano com métricas) |
| `bench restart <variante>` | sobe o processo do motor com outra variante |
| `bench dropcache` | esvazia o cache de páginas das duas máquinas |

### 2.a. Os dados: TPC-H, os mesmos bytes nas duas máquinas

O [TPC-H](https://www.tpc.org/tpch/) é o benchmark clássico de consultas analíticas: 8 tabelas de um atacadista (pedidos, itens, clientes, fornecedores...) e 22 consultas. O fator de escala (SF) dá o tamanho: SF1 ≈ 6 milhões de itens de pedido (`lineitem`), SF10 ≈ 60 milhões. O boot já gerou o SF1 (usado nos experimentos ao vivo) e o SF10 (usado na rodada de referência do E5); para conferir:

```sh
# 2.a.1
bench gen --sf 10

```

Output esperado:
```
(será preenchido com o ensaio nas EC2)
```

**O que observar.** A coluna `iguais`: os dois motores leem **exatamente os mesmos arquivos**. O `tpchgen-cli` é determinístico: mesma versão e mesmo fator de escala produzem os mesmos bytes, então cada máquina gera os seus no disco local (gp3 idêntico) e nenhum motor lê pela rede.

### 2.b. O portão de corretude

```sh
# 2.b.1
bench check --sf 1

```

Output esperado:
```
(será preenchido com o ensaio nas EC2)
```

O `bench check` roda as 22 consultas no modo `resultado`, ordena as linhas e compara os números com tolerância de 0,01. As consultas estão em [`sql/tpch/`](sql/tpch/), com **o mesmo texto nos dois motores**; se um dia o dialeto obrigar, a versão do Spark fica em `sql/spark/` com um comentário, e a coluna `override spark` mostra isso.

### 2.c. As variantes

```sh
# 2.c.1
bench variantes

```

| Variante | Motor | O que muda |
|---|---|---|
| `df` | DataFusion | nada: configuração de fábrica |
| `df-ajustado` | DataFusion | `pushdown_filters` e `reorder_filters` ligados (filtros aplicados durante a leitura do Parquet; vêm **desligados** de fábrica) |
| `spark` | Spark | `spark.driver.memory = 12g` (**desvio anunciado**: o padrão de 1 GB é pequeno demais para o SF10) |
| `spark-ajustado` | Spark | + `spark.sql.shuffle.partitions` = 2 × núcleos (em vez de 200) e broadcast até 64 MB |
| `comet` | Spark | + Apache DataFusion Comet (operadores nativos); 6 GB de heap + 6 GB off-heap |

Duas armadilhas de "configuração padrão" ficam declaradas aqui: o **driver de 1 GB** do Spark (corrigido em todas as variantes) e o **`pushdown_filters` desligado** do DataFusion (que vira o experimento E2).

---

## E0. Calibração: o harness é gargalo?

**Pergunta.** Quanto do tempo medido é do caminho hub → agente → motor, e não do motor?

**Seu palpite.** Anote no caderno.

```sh
# E0.1
bench run e00

```

Output esperado:
```
(será preenchido com o ensaio nas EC2)
```

**O que observar.**
1. `harness_ms` (a diferença entre `e2e_ms` e `exec_ms`) fica em poucos milissegundos no DataFusion: o caminho do harness não pesa nas consultas de centenas de ms.
2. No Spark, até `SELECT 1` custa dezenas de ms dentro do motor: planejar, gerar código e agendar um job tem um custo fixo que o DataFusion não tem.
3. `count(*)` lê quase nada (`bytes_lidos`): o número de linhas está nos metadados do Parquet.

**Por quê.** Seção [1.7](#17-como-fazer-um-benchmark-honesto): o tempo que vale é o `exec_ms`, medido dentro do processo do motor.

---

## E1. Partida a frio

**Pergunta.** Do processo novo até o resultado da Q6: quanto custa ligar cada motor? E a 1ª execução da consulta é mais lenta que a 5ª no mesmo processo?

```sh
# E1.1
bench run e01

```

Output esperado:
```
(será preenchido com o ensaio nas EC2)
```

Cada linha é um **processo novo**: `datafusion-cli` (Rust puro), `datafusion-python`, `pyspark` (Python que sobe uma JVM) e `spark-submit`. `partida_ms` é o tempo até a sessão ficar pronta; `consulta_1_ms` e `consulta_5_ms`, a primeira e a quinta execução no mesmo processo.

**O que observar.**
1. O processo inteiro do DataFusion termina antes de a JVM do Spark ficar pronta.
2. `primeira_sobre_ultima` do Spark é bem maior que a do DataFusion: a JVM interpreta o bytecode, o JIT compila os trechos quentes e o *whole-stage codegen* gera e compila código a cada consulta nova.
3. Compare com o E0: com a sessão **viva**, o custo de partida some. É por isso que serviços que respondem consultas curtas mantêm a sessão aberta (e por que o harness faz isso).

**Por quê.** Seção [1.2](#12-modelo-de-execução): AOT (Rust) × JIT (JVM).

---

## E2. Varredura e filtro

**Pergunta.** Na Q6 (um filtro seletivo sobre `lineitem`) e na Q1 (quase tudo passa no filtro), quem lê mais rápido? Ligar o `pushdown_filters` do DataFusion ajuda? E se o arquivo estiver **ordenado** pela coluna do filtro?

```sh
# E2.1
bench run e02

```

Output esperado:
```
(será preenchido com o ensaio nas EC2)
```

Na primeira vez, o E2 cria duas cópias do `lineitem` com o mesmo writer (mesmos row groups e compressão): `lineitem_desord`, na ordem original, e `lineitem_ord`, ordenada por `l_shipdate`. O sha256 das duas é conferido nas duas máquinas.

**O que observar.**
1. **`df-ajustado` × `df`:** o filtro durante a leitura **não** é sempre melhor. Na Q6, com o arquivo na ordem original, avaliar o filtro coluna a coluna dentro do leitor pode custar mais do que ler as colunas e filtrar depois. É por isso que ele vem desligado de fábrica.
2. **`q6 ordenado`:** os quatro motores leem muito menos (`mb_lidos`) e terminam muito antes. Com o dado ordenado, o mínimo e o máximo de `l_shipdate` de cada row group descartam quase todos os row groups sem abri-los.
3. **Comet × Spark:** a mesma consulta, a mesma JVM, a mesma API; só a varredura e o filtro trocados por código nativo.

**Por quê.** Seção [1.2](#12-modelo-de-execução) e estatísticas do Parquet ([1.3](#13-otimizador)): a ordem física dos dados é um índice que ninguém declarou.

---

## E3. Agregação: poucos e muitos grupos

**Pergunta.** Agrupar `lineitem` em 4 grupos (Q1) e em 1,5 milhão de grupos (`GROUP BY l_orderkey`, no SF1): quem sofre mais com muitos grupos? O número de partições do *shuffle* do Spark importa?

```sh
# E3.1
bench run e03

```

Output esperado:
```
(será preenchido com o ensaio nas EC2)
```

**O que observar.**
1. Com 4 grupos a tabela hash é minúscula; com 1,5 milhão, ela não cabe no cache da CPU e o *shuffle* do Spark grava e relê o resultado parcial de cada partição.
2. **`spark-ajustado` × `spark`:** 200 partições de *shuffle* numa máquina de 2 núcleos são 200 tarefas pequenas. O AQE junta parte delas, mas não todas.
3. `gc_ms` do Spark cresce com o número de grupos; o DataFusion não tem GC.

**Por quê.** Seção [1.2](#12-modelo-de-execução) e [1.4](#14-memória-e-spill).

---

## E4. Joins e otimizador

**Pergunta.** Nos joins do TPC-H (Q3, Q5, Q9, Q18) e numa consulta cujo filtro engana a estimativa (`o_comment LIKE '%unusual%accounts%'`), quem escolhe melhor? Quanto vale o AQE?

```sh
# E4.1
bench run e04

```

Output esperado:
```
(será preenchido com o ensaio nas EC2)
```

Para ver os planos:
```sh
# E4.2
bench explain spark q09 --analyze
bench explain df q09 --analyze
```

**O que observar.**
1. **`spark-sem-aqe` × `spark`:** onde o AQE troca um *sort-merge join* por *broadcast* depois de ver o tamanho real, a diferença aparece. No plano do Spark, procure `AdaptiveSparkPlan isFinalPlan=true` e `BroadcastHashJoin`.
2. **`estimativa_errada`:** nenhum otimizador sabe, antes de executar, quantas linhas o `LIKE` deixa passar. O DataFusion decide o plano antes de começar; o AQE replaneja com o número real.
3. No `EXPLAIN ANALYZE` do DataFusion, procure `DynamicFilter` na varredura: é o filtro gerado pelo lado de construção do join.

**Por quê.** Seção [1.3](#13-otimizador).

---

## E5. TPC-H completo

**Pergunta.** As 22 consultas, nas 5 variantes, com SF10. Qual é a média geométrica de cada uma? Onde fica o Comet? Em quais consultas a ordem se inverte?

A rodada de referência rodou sozinha depois do boot, no SF10: 22 consultas × 5 variantes × (1 aquecimento + 1 medição). Para ler o resultado:

```sh
# E5.1
bench run e05 --relatorio

```

Output esperado:
```
(será preenchido com o ensaio nas EC2)
```

**O que observar.**
1. A **média geométrica** resume as 22 consultas sem deixar a mais lenta dominar a soma. Olhe também a coluna `spark ÷ ...` consulta a consulta: a razão não é a mesma em todas.
2. **`comet nativos`:** quantos operadores do plano final rodaram no Comet. Onde a conta não fecha, houve *fallback* para o Spark (para ver qual operador, `bench explain comet q<NN> --analyze`).
3. A consulta com asterisco divergiu no `bench check` e ficou fora da média.

Para rodar de novo: `bench run e05` (no SF10, de 2 a 3 h; com `--sf 1`, alguns minutos). Para um subconjunto: `bench run e05 --consultas 1,3,9,18 --variantes df,comet`.

**Por quê.** Tudo da Parte I ao mesmo tempo. Este é o número que os benchmarks publicados mostram; o resto do laboratório mostra o que ele esconde.

---

## E6. Dados maiores que a memória

**Pergunta.** Com só **2 GB** para cada motor, três consultas que precisam de muita memória de trabalho (agregação com 1,5 milhão de grupos, ordenação do `lineitem` inteiro por uma coluna de texto, join grande): quem termina, quem despeja em disco, quem morre?

```sh
# E6.1
bench run e06

```

Output esperado:
```
(será preenchido com o ensaio nas EC2)
```

As variantes: `df-2g` (`FairSpillPool` de 2 GB), `spark-2g` (heap de 2 GB) e `comet-2g` (1 GB de heap + 1 GB off-heap). Deixe o dashboard **JVM × Rust** aberto.

**O que observar.**
1. `spill_gb`: os dois motores despejam em disco, mas não nas mesmas consultas.
2. Uma linha com `terminou = não` **não é defeito do laboratório**: é o resultado. Leia a mensagem de erro: "recursos esgotados no pool de memória" (o DataFusion recusa) é diferente de "o processo morreu" (OOM).
3. Para mais pressão, rode no SF10 (`bench run e06 --sf 10`), que já está gerado. Reserve uns 30 minutos.

**Por quê.** Seção [1.4](#14-memória-e-spill).

---

## E7. Consultas curtas e usuários simultâneos

**Pergunta.** Três consultas curtas (um pedido pela chave, a receita de um trimestre, os últimos pedidos de um cliente), com parâmetros sorteados, disparadas por 1, 4 e 16 usuários simultâneos durante 30 s. p50, p95, p99 e vazão?

```sh
# E7.1
bench run e07

```

Output esperado:
```
(será preenchido com o ensaio nas EC2)
```

**O que observar.**
1. O custo fixo por consulta do Spark (planejar, gerar código, agendar um job) aparece aqui muito mais que no TPC-H.
2. Com 16 usuários em 2 núcleos, a latência cresce nos dois: a vazão para de subir quando a CPU satura (veja o dashboard **Recursos**).
3. O p99 conta a história que a média esconde.

**Por quê.** Seção [1.2](#12-modelo-de-execução) e E1.

---

## E8. Formato e lugar do dado

**Pergunta.** A mesma Q1 e a mesma Q6 lendo Parquet do disco local, CSV do disco local e Parquet do **S3**.

```sh
# E8.1
bench run e08

```

Output esperado:
```
(será preenchido com o ensaio nas EC2)
```

Na primeira vez, o E8 gera o CSV do SF1 nas duas máquinas e envia o Parquet do SF1 para o bucket da sessão. O Spark lê `s3a://` com o conector `hadoop-aws` (baixado do Maven Central quando a variante sobe); o DataFusion lê `s3://` com o `object_store` (Rust).

**O que observar.**
1. CSV custa caro nos dois: é preciso ler o arquivo inteiro e converter texto em número, e o Spark ainda lê uma vez a mais para inferir o schema.
2. No S3, cada leitura é uma requisição HTTP: o que conta é quantas requisições e quantos bytes. O Parquet permite ler só as colunas e os row groups necessários.

---

## E9. UDF em Python

**Pergunta.** A mesma conta (valor líquido com desconto e imposto, sobre 6 milhões de linhas) como função nativa, como UDF Python **linha a linha** e como UDF **vetorizada** (lotes Arrow). Quantas vezes mais lenta que a nativa?

```sh
# E9.1
bench run e09

```

Output esperado:
```
(será preenchido com o ensaio nas EC2)
```

As UDFs estão em [`ambiente/motor/motor.py`](ambiente/motor/motor.py): no Spark, `@udf` e `@pandas_udf`; no DataFusion, `udf()` recebendo arrays Arrow (a versão "linha a linha" faz um laço em Python sobre os valores).

**O que observar.**
1. Linha a linha, o tempo vai quase todo para o Python, nos dois motores.
2. No Spark, até a UDF vetorizada atravessa uma fronteira de processo (a JVM manda lotes Arrow para um worker Python). No DataFusion, a UDF roda **no mesmo processo**, sobre os mesmos buffers Arrow.
3. No Comet, o trecho com UDF Python volta para o Spark (*fallback*).

---

## E10. Mesma SQL, mesma resposta?

**Pergunta.** `1/0`, `7/2`, overflow de inteiro, `CAST('12a' AS INT)`, média de decimal, NaN, `date '2024-01-31' + interval '1' month`: os motores respondem igual?

```sh
# E10.1
bench run e10

```

Output esperado:
```
(será preenchido com o ensaio nas EC2)
```

**O que observar.**
1. O Spark 4 liga o **modo ANSI** por padrão: divisão por zero, overflow e conversões inválidas viram **erro**, não `NULL`.
2. Cada diferença é uma decisão de projeto com consequência para quem migra: um job que "funcionava" pode passar a falhar, ou a devolver outro número.
3. O Comet precisa reproduzir a semântica do Spark, inclusive os erros; onde não consegue, faz *fallback*.

---

## E11. Falha no meio da consulta (demonstração)

**Pergunta.** Um executor morre no meio da Q9. O que acontece no Spark? E se o processo do DataFusion morrer?

```sh
# E11.1
bench run e11

```

Output esperado:
```
(será preenchido com o ensaio nas EC2)
```

O E11 sobe um **Spark standalone** na máquina do Spark (1 master, 2 workers de 1 núcleo), roda a Q9 uma vez sem falha e outra matando um executor no meio. Depois faz o mesmo com o DataFusion, matando o processo do motor. No fim, as duas máquinas voltam ao normal.

**O que observar.**
1. O Spark **termina** a consulta: o driver percebe a perda, reexecuta as tarefas perdidas no executor que sobrou e a consulta só demora mais.
2. O DataFusion perde a consulta; o agente sobe um processo novo e quem chamou precisa tentar de novo.

**Por quê.** Seção [1.5](#15-escala-e-falhas). Numa máquina só isso parece detalhe; num job de 4 h em 100 máquinas, é a diferença entre atrasar e recomeçar.

---

## Para ir além

| | Experimento | Como |
|---|---|---|
| X3 | **Rust puro × bindings Python:** `datafusion-cli` × `datafusion-python`, mesma versão, mesmas consultas | `bench run x3` |
| X5 | **Cache frio × quente:** a mesma consulta logo depois de esvaziar o cache de páginas | `bench run x5` |
| X1 | **ClickBench:** um subconjunto do `hits` (100 milhões de linhas), as 43 consultas | a implementar |
| X4 | **Versão × versão:** o mesmo TPC-H com uma versão anterior do DataFusion | a implementar |
| X6 | **Ballista × Spark standalone:** o DataFusion distribuído | a implementar |

### Como o ambiente garante as condições do benchmark
- **Uma máquina por motor**, o mesmo tipo de instância, o mesmo disco (gp3) e o mesmo sistema.
- **Os mesmos bytes:** dados gerados localmente com a mesma versão do `tpchgen-cli`, conferidos por sha256.
- **As mesmas respostas:** `bench check` antes de comparar tempos.
- **O tempo dentro do motor:** o agente mantém a sessão viva; o processo do motor mede `exec_ms` em volta da execução.
- **O mesmo destino do resultado:** executado até o fim e descartado no motor (`noop` / consumo do *stream*).
- **Versões fixadas** na imagem: DataFusion 55.0.0, Spark 4.2.1, Comet 1.2.0, `tpchgen-cli` 4.0.0, JDK 21.

---

## Fechamento: a matriz de decisão

Volte ao [`caderno/previsoes.md`](caderno/previsoes.md) e preencha a matriz de decisão com **os seus números**. Para cada critério (partida e latência, varredura, lote numa máquina, otimizador e joins, dados maiores que a memória, formatos, Python, compatibilidade de SQL, escala e falhas, possibilidade de embutir o motor e custo de operação), anote o experimento, o número e para que lado ele aponta.

Depois, responda de novo à afirmação do início. Por fim, escolha um dos [estudos de caso](casos/estudos-de-caso.md) e defenda a sua escolha em meia página, citando a matriz.

## Referências para aprofundamento

### Apache DataFusion
- [Documentação](https://datafusion.apache.org) e [guia de configuração](https://datafusion.apache.org/user-guide/configs.html)
- [datafusion-python](https://datafusion.apache.org/python/)
- Lamb et al., *Apache Arrow DataFusion: A Fast, Embeddable, Modular Analytic Query Engine*, SIGMOD 2024

### Apache Spark
- [Spark SQL performance tuning](https://spark.apache.org/docs/latest/sql-performance-tuning.html) (AQE, partições de shuffle, broadcast)
- [Modo ANSI do Spark SQL](https://spark.apache.org/docs/latest/sql-ref-ansi-compliance.html)

### Apache DataFusion Comet
- [Documentação](https://datafusion.apache.org/comet/) e [compatibilidade com o Spark](https://datafusion.apache.org/comet/user-guide/compatibility.html)

### Benchmarks
- [TPC-H](https://www.tpc.org/tpch/) e o gerador [`tpchgen-rs`](https://github.com/datafusion-contrib/tpcgen-rs)
- [ClickBench](https://benchmark.clickhouse.com)

## Apêndice: Execução Local

Para rodar no seu computador (Docker com pelo menos 16 GB de memória disponível):

```sh
docker compose up -d
```

A IDE fica em `http://localhost:8080` e o Grafana em `http://localhost:3000`. Localmente não há S3: o E8 compara só Parquet e CSV. No terminal da IDE:

```sh
bench ping
bench gen --sf 1
bench check --sf 1
```

> **Os números locais não são comparáveis aos das EC2:** aqui os dois motores, o hub e o monitoramento dividem a mesma máquina. Use o SF1 nos experimentos (`--sf 1`) se a máquina tiver pouca memória.

Para remover tudo, inclusive os dados: `docker compose down -v`.

## Parabéns!
Você comparou dois motores com os mesmos bytes, as mesmas respostas e as configurações declaradas, e agora sabe **em que eixos** cada um vence: não por hábito, mas por medição.
