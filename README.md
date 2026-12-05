# Apache DataFusion × Apache Spark: benchmark e caso de uso
Author: Prof. Barbosa<br>
Contact: infobarbosa@gmail.com<br>
Github: [infobarbosa](https://github.com/infobarbosa)

> **Em construção.** O laboratório foi ensaiado de ponta a ponta com o `launch-lab.sh` em 05/12/2026 (três `r5.large`), e as saídas esperadas deste README são as desse ensaio. Os experimentos ao vivo usam o SF1; a rodada de referência do E5, o SF10.
>
> **Planeje a aula pelo relógio:** a rodada de referência do E5 (TPC-H completo, 5 variantes) roda sozinha no SF10 logo depois do boot e leva cerca de 1 h 15 min nas `r5.large` (no ensaio, de 21h21 a 22h36), mais uns 15 min de boot e geração dos dados. Os outros experimentos rodam ao vivo no SF1. Suba o ambiente **antes** da aula, ou leia o E5 numa aula seguinte.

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

![Dois caminhos paralelos para a mesma SQL. No Spark, em laranja: Catalyst e plano lógico, regras e CBO com estatísticas, plano físico com join e shuffle, whole-stage codegen com Java gerado e JIT, e tarefas nos executores processando linha a linha em UnsafeRow; uma seta tracejada volta das tarefas para o plano físico, o AQE replanejando no meio da execução com o tamanho real de cada estágio. No DataFusion, em verde-azulado: parser e plano lógico, regras e estatísticas do Parquet, plano físico, operadores vetorizados com SIMD e sem GC, e streams de RecordBatch de 8.192 linhas em colunas Arrow; filtros dinâmicos levam o lado de construção de um join para a varredura do outro lado. Na nota: os dois seguem o mesmo trajeto; a diferença está na execução, e o plano do DataFusion é decidido antes de começar, enquanto o do Spark pode mudar no caminho.](diagramas/01a-dois-caminhos.svg)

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

![O plano físico do Spark sem e com o Comet. Sem o Comet, em laranja, de baixo para cima: FileScan parquet, Filter, HashAggregate parcial, Exchange de shuffle, HashAggregate final e uma Python UDF. Com o Comet, em roxo: CometScan parquet, CometFilter, CometHashAggregate, CometExchange e CometHashAggregate; a Python UDF continua em laranja, com a nota fallback: volta para o Spark, e um CometColumnarToRow converte os lotes Arrow em linhas antes dela. Na nota: os operadores Comet executam código nativo do DataFusion dentro do processo da JVM, via JNI, trocando dados em Arrow; o Spark continua sendo a plataforma, com planejamento, agendamento, shuffle e reexecução; e bench explain comet --analyze mostra onde houve fallback.](diagramas/01b-comet.svg)

## 1.3. Otimizador

- **Spark:** o Catalyst aplica regras (empurrar filtros e projeções, eliminar subconsultas, reordenar joins) e, com estatísticas, escolhe a estratégia de join. O **AQE** (*Adaptive Query Execution*, ligado por padrão desde o Spark 3.2) **replaneja no meio da execução**, com o tamanho real de cada estágio: junta partições pequenas, troca um *sort-merge join* por *broadcast* e divide partições desbalanceadas.
- **DataFusion:** dezenas de regras no plano lógico e no físico, estatísticas lidas do próprio Parquet (contagem de linhas, mínimos e máximos), escolha do lado menor do *hash join* e **filtros dinâmicos**: o lado de construção de um join ou um `TopK` geram, durante a execução, um filtro que é empurrado para a varredura do outro lado. O plano físico, porém, é decidido **antes** de começar.

## 1.4. Memória e spill

- **Spark:** a memória unificada (execução + armazenamento) vive no heap da JVM (ou fora dele, com `spark.memory.offHeap.enabled`). Quando falta, os operadores **despejam em disco** (*spill*); o GC disputa CPU com a consulta. Em modo local, o padrão de `spark.driver.memory` é **1 GB**.
- **DataFusion:** por padrão **não há limite**: ele usa a memória que precisar, e se faltar o processo morre (OOM). Com um `MemoryPool` configurado (ex.: `FairSpillPool` de 2 GB), os operadores que sabem fazer spill (ordenação, agregação, alguns joins) despejam em disco; os que não sabem devolvem erro.

## 1.5. Escala e falhas

![Dois painéis. À esquerda, o Spark: um driver com o plano, o agendador e a linhagem, e dois executores; o executor 2, com as tarefas 2, 4 e 6, morreu no meio da consulta, e o driver reexecuta essas tarefas no executor 1 a partir da linhagem: a consulta só demora mais. À direita, o DataFusion: um processo da aplicação com um SessionContext e quatro partições, uma thread do Tokio por núcleo e repartição em memória; se o processo morre, a consulta se perde e quem embutiu o motor decide tentar de novo. Na nota: o Ballista distribui o DataFusion, e o Comet herda a distribuição e a tolerância a falhas do Spark.](diagramas/01c-escala-falhas.svg)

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

![Topologia na AWS, região us-east-1, VPC padrão, dentro do Security Group lab-dfspark-sg que libera o tráfego entre as três instâncias. O navegador do aluno acessa o lab-bench-hub, com code-server na porta 8080, Grafana na 3000, Prometheus e o harness bench. O hub manda SQL por HTTP e coleta métricas de lab-bench-datafusion, com o agente na porta 7000, o processo do motor com um SessionContext, node_exporter na 9100 e os dados TPC-H SF1 e SF10, e de lab-bench-spark, igual mas com uma SparkSession com o Comet. As duas máquinas de motor leem do bucket S3 da sessão no E8. O AWS CloudShell executa o launch-lab.sh. Na nota: cada motor tem uma máquina inteira de 2 vCPU e 16 GB, os dados são gerados em cada máquina e conferidos por sha256, e o custo é de cerca de 0,38 dólar por hora.](diagramas/02a-topologia.svg)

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
datafusion: 55.0.0 variante=df núcleos=2 rss=0.25 GB
spark: 4.2.1 variante=spark núcleos=2 rss=2.39 GB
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

![O harness. No hub, bench run eXX mede o e2e_ms de ponta a ponta e grava results/eXX-*.csv; bench gen e bench check garantem os mesmos bytes e as mesmas respostas; Prometheus e Grafana mostram os dashboards Recursos e JVM × Rust. O hub envia POST /sql com sql, sf e modo para o agente de cada máquina, na porta 7000. Na máquina do DataFusion, o agente mede RSS de pico, CPU e bytes lidos do processo pelo /proc e expõe /metrics, e o processo do motor mantém um SessionContext vivo e mede o exec_ms por dentro, executando e descartando o resultado. Na máquina do Spark, o agente mede também a heap e o GC da JVM por MXBeans, e o processo do motor mantém uma SparkSession viva, com ou sem Comet, e mede o exec_ms gravando no formato noop. Na nota: trocar de variante é reiniciar o processo do motor; o E1 é a exceção, com um processo novo por medição.](diagramas/02b-harness.svg)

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
  arquivo           MB     sha256 (datafusion)  sha256 (spark)  iguais
  ----------------  -----  -------------------  --------------  ------
  customer.parquet  138.7  474e502ea533         474e502ea533    sim
  lineitem.parquet  2 547  6fdd80bffcae         6fdd80bffcae    sim
  nation.parquet    0.003  416c955d0933         416c955d0933    sim
  orders.parquet    677.1  b2a317c8a931         b2a317c8a931    sim
  part.parquet      68.99  16222aab5cf6         16222aab5cf6    sim
  partsupp.parquet  474.8  003ec09483cc         003ec09483cc    sim
  region.parquet    0.002  c8a743648566         c8a743648566    sim
  supplier.parquet   8.97  dd6e0cd91c55         dd6e0cd91c55    sim
  os dois motores vão ler EXATAMENTE os mesmos bytes
```

**O que observar.** A coluna `iguais`: os dois motores leem **exatamente os mesmos arquivos**. O `tpchgen-cli` é determinístico: mesma versão e mesmo fator de escala produzem os mesmos bytes, então cada máquina gera os seus no disco local (gp3 idêntico) e nenhum motor lê pela rede.

### 2.b. O portão de corretude

```sh
# 2.b.1
bench check --sf 1

```

Output esperado:
```
  consulta  linhas  df   spark  comet  override spark
  --------  ------  ---  -----  -----  --------------
  q01            4  ref  ok     ok
  q02          100  ref  ok     ok
  q03           10  ref  ok     ok
  q04            5  ref  ok     ok
  q05            5  ref  ok     ok
  q06            1  ref  ok     ok
  q07            4  ref  ok     ok
  q08            2  ref  ok     ok
  q09          175  ref  ok     ok
  q10           20  ref  ok     ok
  q11         1048  ref  ok     ok
  q12            2  ref  ok     ok
  q13           42  ref  ok     ok
  q14            1  ref  ok     ok
  q15            1  ref  ok     ok
  q16       18 314  ref  ok     ok
  q17            1  ref  ok     ok
  q18           57  ref  ok     ok
  q19            1  ref  ok     ok
  q20          186  ref  ok     ok
  q21          100  ref  ok     ok
  q22            7  ref  ok     ok

  as 22 consultas devolvem a mesma resposta em df, spark, comet

resultados: /home/coder/bench/results/check-20261205T201136Z.csv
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
E0. O harness é gargalo? SELECT 1, count(*) só com metadados e o custo do caminho hub → agente → motor.
  variante  consulta        exec_ms  e2e_ms  harness_ms  bytes_lidos
  --------  --------------  -------  ------  ----------  -----------
  df        select_1          0.534    2.38        1.85            0
  df        count_lineitem    0.878    2.72        1.84            0
  spark     select_1          117.0   264.7       147.7       32 524
  spark     count_lineitem    208.3   281.1       72.80      266 592

resultados: /home/coder/bench/results/e00-20261205T201506Z.csv
```

**O que observar.**
1. `harness_ms` (a diferença entre `e2e_ms` e `exec_ms`) fica em poucos milissegundos no DataFusion: o caminho do harness não pesa nas consultas de centenas de ms.
2. No Spark, até `SELECT 1` custa cerca de 100 ms dentro do motor: planejar, gerar código e agendar um job tem um custo fixo que o DataFusion não tem.
3. `count(*)` lê quase nada (`bytes_lidos`): o número de linhas está nos metadados do Parquet.
4. No Spark, `harness_ms` também é maior (de 70 a 150 ms). Fora do `exec_ms` ficam as chamadas do Python para a JVM (Py4J) que o processo do motor faz antes e depois de cada consulta, como a leitura do tempo de GC. Nas consultas do TPC-H, de segundos, isso pesa pouco; no E7, que mede de ponta a ponta consultas de centenas de ms, pesa contra o Spark e o Comet.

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
E1. Partida a frio: um processo NOVO para cada medição (Rust puro, Python + Rust, Python + JVM).
  motor       programa              total_ms  partida_ms  consulta_1_ms  consulta_5_ms  primeira_sobre_ultima
  ----------  --------------------  --------  ----------  -------------  -------------  ---------------------
  datafusion  datafusion-cli #1        1 061           —            209            209                      1
  datafusion  datafusion-cli #2        1 060           —            212            207                   1.02
  datafusion  datafusion-cli #3        1 042           —            218            199                   1.10
  datafusion  datafusion-python #1     1 501       426.0          203.2          187.7                   1.08
  datafusion  datafusion-python #2     1 485       430.9          200.2          188.0                   1.07
  datafusion  datafusion-python #3     1 483       440.4          198.9          189.9                   1.05
  spark       pyspark #1              25 176       9 145          4 906          1 192                   4.12
  spark       pyspark #2              25 144       8 827          5 085          1 106                   4.60
  spark       pyspark #3              24 851       8 695          4 945          1 068                   4.63
  spark       spark-submit #1         25 033       7 084          4 806          1 218                   3.95
  spark       spark-submit #2         26 442       7 318          5 016          1 205                   4.16
  spark       spark-submit #3         26 057       7 170          4 944          1 348                   3.67

resultados: /home/coder/bench/results/e01-20261205T223622Z.csv
```

Cada linha é um **processo novo**: `datafusion-cli` (Rust puro), `datafusion-python`, `pyspark` (Python que sobe uma JVM) e `spark-submit`. `partida_ms` é o tempo até a sessão ficar pronta; `consulta_1_ms` e `consulta_5_ms`, a primeira e a quinta execução no mesmo processo.

**O que observar.**
1. O processo inteiro do DataFusion termina antes de a JVM do Spark ficar pronta.
2. `primeira_sobre_ultima`: no Spark, a 1ª execução da Q6 leva cerca de 4 vezes a 5ª (5 s × 1,2 s); no DataFusion, as cinco levam o mesmo tempo. A JVM interpreta o bytecode, o JIT compila os trechos quentes e o *whole-stage codegen* gera e compila código a cada consulta nova; o Rust já chega compilado.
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
E2. Varredura e filtro: Q6 e Q1, filtro aplicado na leitura (pushdown) e dado ordenado × desordenado.
    lineitem_desord: 159 MB, sha256 IGUAL nas duas máquinas
    lineitem_ord: 151 MB, sha256 IGUAL nas duas máquinas
  variante     consulta        exec_ms  cpu_pct  mb_lidos  rss_pico_gb  erro
  -----------  --------------  -------  -------  --------  -----------  ----
  df           q6                191.4    96.66     58.40        0.270
  df           q1                614.3    97.67     63.84        0.264
  df           q6 desordenado    208.6    98.26     37.07        0.341
  df           q6 ordenado       34.12    58.62      4.77        0.345
  df-ajustado  q6                454.1    94.68     58.40        0.246
  df-ajustado  q1                622.5    97.19     63.84        0.244
  df-ajustado  q6 desordenado    505.9    95.87     37.07        0.321
  df-ajustado  q6 ordenado       83.06    54.18      4.77        0.318
  spark        q6                1 439    102.5     82.98        0.842
  spark        q1               11 484    98.74     74.76         2.39
  spark        q6 desordenado    725.7    102.7     39.80         2.43
  spark        q6 ordenado       386.0    114.0      5.75         2.43
  comet        q6                548.8    116.6     59.48        0.753
  comet        q1                2 002    101.9     65.11        0.800
  comet        q6 desordenado    566.9    112.0     38.16        0.816
  comet        q6 ordenado       313.6    121.2      5.85        0.864

resultados: /home/coder/bench/results/e02-20261205T210502Z.csv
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
E3. Agregação: 4 grupos × milhões de grupos (tabela hash, shuffle e o número de partições).
  variante        consulta             exec_ms  cpu_pct  rss_pico_gb  gc_ms  erro
  --------------  -------------------  -------  -------  -----------  -----  ----
  df              poucos_grupos          448.1    95.96        0.259      —
  df              um_grupo_por_pedido    444.4    97.88        0.452      —
  df              peca_fornecedor        556.7    97.90        0.376      —
  df              pedidos_distintos      182.6    98.59        0.362      —
  spark           poucos_grupos          7 015    99.14         2.13     83
  spark           um_grupo_por_pedido    5 659    99.30         2.15     50
  spark           peca_fornecedor        5 282    98.17         2.16     25
  spark           pedidos_distintos      2 335    100.6         2.16      0
  spark-ajustado  poucos_grupos          7 233    99.54         2.00     99
  spark-ajustado  um_grupo_por_pedido    5 508    99.32         2.02     51
  spark-ajustado  peca_fornecedor        5 150    100.1         2.02     29
  spark-ajustado  pedidos_distintos      2 496    99.74         2.04      0
  comet           poucos_grupos          1 355    104.1        0.749      0
  comet           um_grupo_por_pedido    1 789    100.4         1.17     39
  comet           peca_fornecedor        1 818    100.6         1.30     12
  comet           pedidos_distintos      569.5    104.5         1.32      7

resultados: /home/coder/bench/results/e03-20261205T204640Z.csv
```

**O que observar.**
1. **No Spark, a consulta com 4 grupos é a mais lenta.** Não é o agrupamento: é a aritmética. A Q1 soma produtos de `decimal(15,2)`, e o resultado passa de 18 dígitos de precisão; a partir daí o Spark sai do caminho rápido (inteiros de 64 bits) e passa a calcular com objetos `BigDecimal`. A mesma Q1 com as colunas convertidas para `double` roda cerca de 4,5 vezes mais rápido no Spark. O DataFusion e o Comet calculam decimais em inteiros de 128 bits, em lote.
2. Com 1,5 milhão de grupos, a tabela hash não cabe no cache da CPU e o *shuffle* do Spark grava e relê o resultado parcial de cada partição.
3. **`spark-ajustado` × `spark`:** quase nenhuma diferença no SF1. As 200 partições de *shuffle* viram tarefas minúsculas, mas o AQE já junta as partições pequenas depois do *shuffle*: o ajuste manual que era obrigatório antes do AQE perdeu importância.
4. `gc_ms`: o Spark gasta dezenas de ms por consulta em coleta de lixo; o DataFusion não tem GC.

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
E4. Joins e otimizador: Q3, Q5, Q9, Q18 e um join com estimativa errada (onde o AQE do Spark pode vencer).
  variante       consulta           exec_ms  cpu_pct  rss_pico_gb  erro
  -------------  -----------------  -------  -------  -----------  ----
  df             q3                   294.3    91.73        0.353
  df             q5                   393.5    94.03        0.361
  df             q9                   554.0    94.76        0.477
  df             q18                  909.8    96.18        0.700
  df             estimativa_errada    390.4    92.21        0.485
  spark          q3                   4 646    99.54         2.28
  spark          q5                   6 674    99.19         2.53
  spark          q9                   6 450    99.22         2.57
  spark          q18                 11 254    98.50         3.35
  spark          estimativa_errada    5 947    99.37         3.41
  spark-sem-aqe  q3                   8 329    101.8         1.74
  spark-sem-aqe  q5                  12 642    99.00         2.44
  spark-sem-aqe  q9                  20 757    98.19         2.67
  spark-sem-aqe  q18                 11 037    99.89         2.61
  spark-sem-aqe  estimativa_errada    9 154    95.70         2.63
  comet          q3                   2 432    101.8         1.19
  comet          q5                   3 066    100.5         1.73
  comet          q9                   2 707    101.0         2.16
  comet          q18                  3 733    100.7         2.52
  comet          estimativa_errada    1 831    100.5         2.19

resultados: /home/coder/bench/results/e04-20261205T205102Z.csv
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
E5. TPC-H completo: 22 consultas × 5 variantes, média geométrica e razão consulta a consulta.
  df: e05-20261205T212058Z.csv
  df-ajustado: e05-20261205T212058Z.csv
  spark: e05-20261205T212058Z.csv
  spark-ajustado: e05-20261205T212058Z.csv
  comet: e05-20261205T212058Z.csv
  consulta    df ms   df-ajustado ms  spark ms  spark-ajustado ms  comet ms  spark ÷ df  spark ÷ df-ajustado  spark ÷ spark-ajustado  spark ÷ comet  comet nativos
  ----------  ------  --------------  --------  -----------------  --------  ----------  -------------------  ----------------------  -------------  -------------
  q01          6 015           6 184   106 170            107 675    15 222       17.65                17.17                   0.986           6.97  17/23
  q02          868.7           1 255    13 606             10 295     6 081       15.66                10.84                    1.32           2.24  107/128
  q03          2 788           3 751    41 255             29 996    15 900       14.80                11.00                    1.38           2.59  46/57
  q04          1 506           3 012    28 720             27 958     8 727       19.07                 9.53                    1.03           3.29  35/45
  q05          3 843           5 715    61 026             49 711    25 111       15.88                10.68                    1.23           2.43  81/98
  q06          1 846           4 506     6 574              7 540     2 236        3.56                 1.46                   0.872           2.94  13/16
  q07          5 355           4 374    54 722             39 145    25 046       10.22                12.51                    1.40           2.18  74/92
  q08          4 193           5 794    23 875             22 380     8 087        5.69                 4.12                    1.07           2.95  100/120
  q09          7 233          14 878    54 326             50 372    21 011        7.51                 3.65                    1.08           2.59  79/96
  q10          3 512           4 482    30 580             28 834    13 220        8.71                 6.82                    1.06           2.31  58/72
  q11          741.3           1 147     4 711              4 867     1 563        6.36                 4.11                   0.968           3.01  21/58
  q12          2 654           4 756    18 298             19 187     8 064        6.90                 3.85                   0.954           2.27  32/43
  q13          3 281           4 101    35 964             34 022     7 381       10.96                 8.77                    1.06           4.87  35/45
  q14          1 786           2 097    12 091             11 965     3 619        6.77                 5.77                    1.01           3.34  29/36
  q15          3 485           5 091    23 355             24 741     6 473        6.70                 4.59                   0.944           3.61  29/37
  q16          604.7           821.6    10 781              5 470     3 796       17.83                13.12                    1.97           2.84  47/60
  q17          8 101           6 414    71 318             71 252    18 058        8.80                11.12                    1.00           3.95  44/53
  q18         18 821           6 267   104 353             98 837    29 891        5.54                16.65                    1.06           3.49  75/94
  q19          3 092           3 497    13 409             11 553     6 154        4.34                 3.83                    1.16           2.18  28/36
  q20          2 933           3 270    12 475             11 341     3 748        4.25                 3.82                    1.10           3.33  75/93
  q21          8 466          13 771   121 029            111 720    78 259       14.30                 8.79                    1.08           1.55  75/89
  q22          658.9           1 351    12 084             11 325     3 519       18.34                 8.95                    1.07           3.43  29/39
  média geo.   2 915           3 820    26 770             24 153     9 064        9.18                 7.01                    1.11           2.95
  média geométrica sobre 22 consultas válidas em todas as variantes
resultados: /home/coder/bench/results/e05-relatorio-20261205T223617Z.csv
[exited with code 0]
```

**O que observar.**
1. A **média geométrica** resume as 22 consultas sem deixar a mais lenta dominar a soma. No ensaio: DataFusion 2,9 s, Comet 9,1 s, Spark 26,8 s. O Spark é 9 vezes mais lento que o DataFusion e 3 vezes mais lento que o Comet nessa máquina de 2 vCPU. Olhe também a coluna `spark ÷ ...` consulta a consulta: a razão vai de 3,6 (Q6) a 19 (Q4).
2. **`df-ajustado` × `df`:** o `pushdown_filters` piora a maioria das consultas (média geométrica de 2,9 s para 3,8 s), mas derruba a Q18 de 18,8 s para 6,3 s. Uma configuração não é "boa" ou "ruim": depende da consulta.
3. **`spark-ajustado` × `spark`:** só 1,1 vez mais rápido. Com o AQE, o ajuste das partições de *shuffle* deixou de ser decisivo.
4. **`comet nativos`:** quantos operadores do plano final rodaram no Comet. Onde a conta não fecha, houve *fallback* para o Spark (para ver qual operador, `bench explain comet q<NN> --analyze`).
5. Uma consulta com asterisco divergiu no `bench check` e ficaria fora da média (no ensaio, nenhuma divergiu).
6. Lembre que o Spark tem 12 GB de heap numa máquina de 16 GB: sobra pouco cache de páginas para os 3,9 GB do SF10, que o DataFusion mantém inteiros em memória. Isso pode explicar parte da diferença; outra parte, medida no E3, vem da aritmética de decimais.

Para rodar de novo: `bench run e05 --reps 1 --warmup 1` (no SF10, cerca de 1 h 15 min; com `--sf 1`, alguns minutos). Para um subconjunto: `bench run e05 --consultas 1,3,9,18 --variantes df,comet`.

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
E6. Dados maiores que a memória: 2 GB para cada motor, spill para disco, e quem não termina.
    ERRO: DataFusion error: Resources exhausted: Failed to allocate additional 337.0 MB for SortPreservingMergeExec[0] with 0.0 B already allocated for this res
  variante  consulta             terminou  exec_ms  spill_gb  rss_pico_gb  gc_ms  erro
  --------  -------------------  --------  -------  --------  -----------  -----  ------------------------------------------------------------------------------------------------------------------------------------------------------
  df-2g     um_grupo_por_pedido  sim         494.7         0        0.470      —
  df-2g     ordena_tudo          não                                 1.04         DataFusion error: Resources exhausted: Failed to allocate additional 337.0 MB for SortPreservingMergeExec[0] with 0.0 B already allocated for this res
  df-2g     join_grande          sim         497.1         0        0.960      —
  spark-2g  um_grupo_por_pedido  sim        12 781         0         1.36    413
  spark-2g  ordena_tudo          sim        22 112         0         1.54    539
  spark-2g  join_grande          sim        10 876         0         2.05    227
  comet-2g  um_grupo_por_pedido  sim         5 106         0        0.898    162
  comet-2g  ordena_tudo          sim        10 034         0         1.58    221
  comet-2g  join_grande          sim         3 629         0         1.63      0

resultados: /home/coder/bench/results/e06-20261205T210102Z.csv
```

As variantes: `df-2g` (`FairSpillPool` de 2 GB), `spark-2g` (heap de 2 GB) e `comet-2g` (1 GB de heap + 1 GB off-heap). Deixe o dashboard **JVM × Rust** aberto.

**O que observar.**
1. **O DataFusion não termina a ordenação** do `lineitem` inteiro: o `SortPreservingMergeExec`, que junta as partes ordenadas, pede mais memória do que o pool de 2 GB deixa e devolve `Resources exhausted`. O Spark e o Comet terminam as três consultas.
2. Uma linha com `terminou = não` **não é defeito do laboratório**: é o resultado. "Recursos esgotados no pool de memória" (o DataFusion recusa e o processo continua vivo) é diferente de "o processo morreu" (OOM).
3. No SF1, ninguém despeja em disco (`spill_gb` = 0): 2 GB bastam para o Spark e o Comet. A ordenação falha no DataFusion antes de chegar a despejar.
4. Para mais pressão, rode no SF10 (`bench run e06 --sf 10`), que já está gerado. Reserve uns 30 minutos.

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
E7. Consultas curtas com 1, 4 e 16 usuários simultâneos: p50, p95, p99 e vazão.
  variante  concorrência  consultas_s  p50_ms  p95_ms  p99_ms  erros
  --------  ------------  -----------  ------  ------  ------  -----
  df        1 usuários          12.77   57.56   167.1   173.3      0
  df        4 usuários          14.47   198.5   672.9   905.5      0
  df        16 usuários         15.33   800.9   2 548   2 853      0
  spark     1 usuários           1.77   438.3   1 270   1 606      0
  spark     4 usuários           2.33   1 715   2 918   3 193      0
  spark     16 usuários          2.70   5 948  11 210  11 469      0
  comet     1 usuários           3.07   284.6   622.5   927.5      0
  comet     4 usuários           4.87   828.2   1 366   1 501      0
  comet     16 usuários          6.13   2 321   4 791   4 891      0

resultados: /home/coder/bench/results/e07-20261205T202404Z.csv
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
E8. Formato e lugar do dado: Parquet em disco local, CSV em disco local e Parquet no S3.
  variante  consulta e fonte  exec_ms  cpu_pct  mb_lidos  erro
  --------  ----------------  -------  -------  --------  ----
  df        q1 parquet          616.1    95.77     63.84
  df        q6 parquet          193.0    95.87     58.40
  df        q1 csv              2 918    99.05     765.9
  df        q6 csv              2 362    98.86     765.9
  df        q1 s3               1 518    40.84         0
  df        q6 s3               1 117    23.27     0.000
  spark     q1 parquet         11 674    99.11     74.76
  spark     q6 parquet          1 307    102.5     82.99
  spark     q1 csv             16 929    97.08     766.5
  spark     q6 csv              9 783    96.96     766.3
  spark     q1 s3              13 056    91.95     79.27
  spark     q6 s3               1 395    102.9     0.058

resultados: /home/coder/bench/results/e08-20261205T203653Z.csv
```

Na primeira vez, o E8 gera o CSV do SF1 nas duas máquinas e envia o Parquet do SF1 para o bucket da sessão. O Spark lê `s3a://` com o conector `hadoop-aws` (baixado do Maven Central quando a variante sobe); o DataFusion lê `s3://` com o `object_store` (Rust).

**O que observar.**
1. CSV custa caro nos dois: é preciso ler o arquivo inteiro e converter texto em número, e o Spark ainda lê uma vez a mais para inferir o schema.
2. No S3, cada leitura é uma requisição HTTP: o que conta é quantas requisições e quantos bytes. O Parquet permite ler só as colunas e os row groups necessários.
3. `mb_lidos` conta só o que o processo lê do disco (ou do cache de páginas); o que chega pela rede, do S3, não entra. Por isso a linha `s3` mostra quase zero.

---

## E9. UDF em Python

**Pergunta.** A mesma conta (valor líquido com desconto e imposto, sobre 6 milhões de linhas) como função nativa, como UDF Python **linha a linha** e como UDF **vetorizada** (lotes Arrow). Quantas vezes mais lenta que a nativa?

```sh
# E9.1
bench run e09

```

Output esperado:
```
E9. UDF em Python: função nativa × UDF linha a linha × UDF vetorizada (Arrow), nos dois motores.
  variante  função          exec_ms  vezes_a_nativa  cpu_pct  rss_pico_gb  erro
  --------  --------------  -------  --------------  -------  -----------  ----
  df        nativa            246.3               1    97.46        0.310
  df        udf_linha         3 822           15.52    55.47        0.294
  df        udf_vetorizada    447.3            1.82    92.78        0.300
  spark     nativa            2 428               1    101.3         1.65
  spark     udf_linha        16 200            6.67    98.46         1.84
  spark     udf_vetorizada    7 203            2.97    99.27         1.99
  comet     nativa            2 235               1    102.0         1.53
  comet     udf_linha        16 033            7.17    97.92         1.84
  comet     udf_vetorizada    6 048            2.71    99.04         2.04

resultados: /home/coder/bench/results/e09-20261205T202929Z.csv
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
E10. Mesma SQL, mesma resposta? Casos de borda nos dois motores (e no Comet).
  caso               df                                                                  spark                                                               comet                                                               iguais?
  -----------------  ------------------------------------------------------------------  ------------------------------------------------------------------  ------------------------------------------------------------------  -------
  divisao_por_zero   ERRO: DataFusion error: Arrow error: Divide by zero error           ERRO: [DIVIDE_BY_ZERO] Division by zero. Use `try_divide` to toler  ERRO: [DIVIDE_BY_ZERO] Division by zero. Use `try_divide` to toler  NÃO
  divisao_inteira                                                                     3                                                                 3.5                                                                 3.5  NÃO
  overflow_inteiro                                                          -2147483648  ERRO: [ARITHMETIC_OVERFLOW] overflow. Use 'try_add' to tolerate ov  ERRO: [ARITHMETIC_OVERFLOW] overflow. Use 'try_add' to tolerate ov  NÃO
  texto_para_numero  ERRO: DataFusion error: Optimizer rule 'simplify_expressions' fail  ERRO: [CAST_INVALID_INPUT] The value '12a' of the type "STRING" ca  ERRO: [CAST_INVALID_INPUT] The value '12a' of the type "STRING" ca  NÃO
  media_de_decimal                                                             1.666666                                                            1.666667                                                            1.666667  NÃO
  nan_e_maximo       NaN                                                                 NaN                                                                 NaN                                                                 sim
  nan_igual_nan      True                                                                True                                                                True                                                                sim
  fim_do_mes                                                                 2024-02-29                                                          2024-02-29                                                          2024-02-29  sim
  data_invalida      ERRO: DataFusion error: Optimizer rule 'simplify_expressions' fail  ERRO: [CAST_INVALID_INPUT] The value '2024-02-30' of the type "STR  ERRO: [CAST_INVALID_INPUT] The value '2024-02-30' of the type "STR  NÃO
  modulo_negativo                                                                    -1                                                                  -1                                                                  -1  sim
  not_in_com_nulo                                                                     0                                                                   0                                                                   0  sim
  arredonda_meio     3.0, 3.0                                                            3.0, 3.0                                                            3.0, 3.0                                                            sim
  concat_com_nulo    ab                                                                  None                                                                None                                                                NÃO

  bench check SF1: nenhuma consulta do TPC-H divergiu

resultados: /home/coder/bench/results/e10-20261205T203402Z.csv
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
E11 (demonstração). Falha no meio da consulta: o Spark reexecuta as tarefas perdidas; o DataFusion perde a consulta.
    spark://127.0.0.1:7077 com 2 workers de 1 núcleo e 6g
  variante       cenário                  terminou  exec_ms  erro
  -------------  -----------------------  --------  -------  ---------------------------------------------
  spark-cluster  q9 sem falha             sim        14 175
  spark-cluster  q9 com 1 executor morto  sim        21 976
  df             q9 sem falha             sim         492.3
  df             q9 com o processo morto  não             —  Remote end closed connection without response

resultados: /home/coder/bench/results/e11-20261205T203451Z.csv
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

No ensaio (`r5.large`):

```sh
# X3.1
bench run x3

```

Output esperado:
```
X3. Rust puro × bindings Python: datafusion-cli × datafusion-python, com as mesmas consultas e a mesma versão.
  programa           consulta  melhor_ms  pior_ms
  -----------------  --------  ---------  -------
  datafusion-cli     q01           6 285    6 309
  datafusion-python  q01           6 037    6 123
  datafusion-cli     q03           3 190    3 286
  datafusion-python  q03           2 812    2 853
  datafusion-cli     q06           1 947    1 977
  datafusion-python  q06           1 830    1 855
  datafusion-cli     q09           7 475    7 528
  datafusion-python  q09           7 017    7 188
  datafusion-cli     q18          19 806   21 281
  datafusion-python  q18          18 954   19 306

resultados: /home/coder/bench/results/x3-20261205T211546Z.csv
```

Com a mesma versão do DataFusion, o `datafusion-python` não perde para o `datafusion-cli` no SF10 (fica até 12 % à frente): o trabalho pesado roda em Rust nos dois, e o Python só monta o plano e recebe os lotes. As configurações de fábrica dos dois programas não são idênticas; para investigar a diferença, compare `SHOW ALL` no `datafusion-cli` com `information_schema.df_settings` no Python.

```sh
# X5.1
bench run x5

```

Output esperado:
```
X5. Cache frio × quente: a mesma consulta logo depois de esvaziar o cache de páginas e depois, com ele cheio.
  variante  consulta  frio_ms  quente_ms  frio_sobre_quente
  --------  --------  -------  ---------  -----------------
  df        q01         800.0      630.8               1.27
  df        q06         365.1      200.7               1.82
  spark     q01        12 690     11 743               1.08
  spark     q06         1 288      994.7               1.29

resultados: /home/coder/bench/results/x5-20261205T204316Z.csv
```

O cache frio custa mais ao DataFusion (até 1,8 vez) do que ao Spark (até 1,3 vez): quando o motor gasta pouca CPU por byte, o disco passa a pesar no tempo total.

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
