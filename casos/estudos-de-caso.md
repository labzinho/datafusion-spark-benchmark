# Estudos de caso

Escolha **um** caso e escreva meia página defendendo a sua escolha: DataFusion (embutido ou como motor de um sistema), Spark, Spark com o Comet ou uma combinação. **Cite os seus números** da matriz de decisão. Cada caso tem uma "pegadinha" que puxa para um lado sem decidir sozinha.

## 1. API analítica multi-tenant
Um SaaS expõe uma API em que cada cliente filtra e agrega os próprios eventos (até alguns GB por cliente, em Parquet no S3). São milhares de requisições por minuto, cada uma precisa responder em menos de 1 s, e o time é de engenheiros de backend em Rust e Go.

## 2. ETL noturno de 50 TB
Uma empresa tem centenas de jobs PySpark, escritos ao longo de 6 anos, que processam 50 TB por noite num cluster. O custo do cluster cresce todo ano e a diretoria quer cortá-lo, mas ninguém aceita reescrever os jobs.

## 3. Startup construindo um banco de dados
Uma startup vai lançar um banco especializado (séries temporais, busca vetorial ou logs) e precisa de um motor SQL completo: parser, otimizador, execução vetorizada e Parquet. São 6 engenheiros.

## 4. Consultas ad hoc num lake Iceberg
Analistas consultam um lake Iceberg de 20 TB, mas 95 % das consultas tocam menos de 5 GB (uma partição por dia ou por região). Hoje cada consulta sobe um cluster Spark sob demanda e leva 3 minutos para começar.

## 5. Plataforma de features para ML
Cientistas de dados escrevem as transformações de features em Python (pandas e UDFs próprias) sobre 2 TB de eventos por dia, e treinam modelos com MLlib. O pipeline roda de hora em hora e não pode falhar quando uma máquina cai.

---

<details>
<summary>Para o professor: as pegadinhas</summary>

1. **API multi-tenant:** latência, partida e concorrência (E1, E7) puxam para o DataFusion **embutido** no serviço; a pegadinha é achar que precisa de um cluster. Cada requisição é pequena; o que importa é p99 e memória por processo.
2. **ETL de 50 TB:** o volume e as centenas de jobs PySpark prendem ao Spark (escala, falhas, API). A resposta defensável é o **Spark com o Comet**: mesmos jobs, operadores nativos, sem reescrita. Medir os fallbacks (E5) antes de prometer economia.
3. **Startup de banco:** DataFusion como **biblioteca**, que é o uso para o qual ele nasceu. O Spark não é embutível.
4. **Ad hoc no lake:** a forma é "lote numa máquina só" (E1, E5): uma máquina com DataFusion (ou outro motor local) responde antes de o cluster subir. A pegadinha são os 20 TB: o tamanho do lake não é o tamanho da consulta.
5. **Features com UDFs e MLlib:** UDFs Python, MLlib e tolerância a falhas (E9, E11) puxam para o Spark. O DataFusion vence nas UDFs vetorizadas, mas não tem o resto do ecossistema nem reexecução de tarefas.

</details>
