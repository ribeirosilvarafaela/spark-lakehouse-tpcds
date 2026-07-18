# Spark Lakehouse TPC-DS

Plataforma local de Engenharia de Dados que processa TPC-DS com PySpark, orquestra pipelines independentes no Airflow e persiste Bronze, Silver e Gold em Apache Iceberg sobre MinIO.

O projeto privilegia profundidade: ingestão incremental e idempotente, modelagem analítica, evolução de schema/partição, manutenção, qualidade e experimentos de performance. O fator de escala é configurável; `SF=1` é o smoke test e `SF=100+` é o cenário de benchmark.

## Arquitetura

```mermaid
flowchart LR
    G["DuckDB TPC-DS generator"] -->|"Parquet por batch"| R["Raw / volume local"]
    R -->|"Spark MERGE"| B["Bronze / Iceberg"]
    B -->|"clean + joins + enrich"| S["Silver / Iceberg"]
    S -->|"aggregate + upsert"| A["Gold / Iceberg"]
    B & S & A --> M["MinIO / S3"]
    AF["Airflow"] -.-> G & B & S & A
    AF -.-> Q["Data Quality"]
    AF -.-> O["Maintenance + Benchmark"]
```

O gerador DuckDB implementa o benchmark TPC-DS e só produz Raw. Spark executa todo o processamento de dados. O catálogo Hadoop do Iceberg usa `S3FileIO` diretamente no MinIO, eliminando um serviço de catálogo extra para este ambiente de um único cluster.

## Stack

| Componente | Versão pinada | Papel |
|---|---:|---|
| Apache Spark / PySpark | 3.5.7 | processamento distribuído |
| Apache Iceberg | 1.11.0 | formato de tabela Lakehouse |
| Apache Airflow | 2.10.5 | orquestração e retry |
| MinIO | release pinado | object storage S3-compatible |
| DuckDB TPC-DS | 1.4.1 | geração determinística do benchmark |
| PostgreSQL | 16 | metadados do Airflow |

## Execução rápida

Pré-requisitos: Docker Compose v2, pelo menos 8 GB de RAM disponíveis e portas `8080`, `8081`, `8088`, `8090`, `9000` e `9001` livres.

```bash
cp .env.example .env
docker compose --profile tools build
docker compose up -d
docker compose ps
```

Acesse:

- Airflow: <http://localhost:8088> (`admin` / `admin`, somente local)
- SQL UI: <http://localhost:8090> (somente leitura, máximo de 200 linhas)
- Spark master: <http://localhost:8080>
- MinIO console: <http://localhost:9001> (`admin` / `minioadmin` por padrão)

Ative o DAG `tpcds_generate` e execute-o. Ele dispara a cadeia `bronze_ingestion → silver_transform → gold_build → data_quality`, preservando o `batch_id` entre DAGs. Quatro datas lógicas diferentes cobrem os quatro shards incrementais padrão da fato.

O primeiro build baixa imagens, Spark e JARs Maven. Depois disso, a execução do pipeline não depende de serviços de nuvem.

## Consultas SQL

A SQL UI aceita `SELECT`, `SHOW`, `DESCRIBE` e `EXPLAIN`; execute com o botão ou `Ctrl+Enter`.

```sql
SHOW NAMESPACES IN lakehouse;
SHOW TABLES IN lakehouse.silver;
SELECT * FROM lakehouse.silver.sales_enriched LIMIT 20;
```

Para usar o terminal:

```bash
docker compose exec airflow-scheduler spark-sql
```

## Fluxo de dados

1. `tpcds_generate`: gera dimensões completas e um shard determinístico de `store_sales`; publica arquivos Parquet em `Raw/batch_id=...` por troca atômica de diretório.
2. `bronze_ingestion`: infere schema Parquet, adiciona metadados de auditoria, evolui novas colunas e executa `MERGE INTO` por chave natural.
3. `silver_transform`: limpa e enriquece vendas com data, item, loja, cliente e endereço; usa broadcast explícito nas dimensões pequenas.
4. `gold_build`: mantém `daily_store_sales` e `customer_value` por upsert idempotente.
5. `data_quality`: persiste resultados e falha o DAG em violações de PK, FK, domínio, volume ou freshness.

## DAGs

| DAG | Agenda | Responsabilidade |
|---|---|---|
| `tpcds_generate` | manual | geração Raw incremental |
| `bronze_ingestion` | acionado | schema + MERGE Bronze |
| `silver_transform` | acionado | limpeza, joins e enriquecimento |
| `gold_build` | acionado | marts analíticos |
| `data_quality` | acionado | quality gates |
| `iceberg_maintenance` | domingo 03:00 | compactação, snapshots e órfãos |
| `spark_benchmark` | manual | baseline vs otimizações |

Todos os jobs têm dois retries, timeout, logs centralizados no Airflow e `max_active_runs=1` onde concorrência sobre o mesmo batch seria indesejada.

## Backfill

Cada data lógica seleciona `ordinal(data) % batch_count`; quatro datas consecutivas carregam os quatro shards.

```bash
docker compose exec airflow-scheduler airflow dags trigger tpcds_generate --exec-date 2026-01-01T00:00:00+00:00
docker compose exec airflow-scheduler airflow dags trigger tpcds_generate --exec-date 2026-01-02T00:00:00+00:00
docker compose exec airflow-scheduler airflow dags trigger tpcds_generate --exec-date 2026-01-03T00:00:00+00:00
docker compose exec airflow-scheduler airflow dags trigger tpcds_generate --exec-date 2026-01-04T00:00:00+00:00
```

Reexecutar uma data é seguro: Raw detecta `_SUCCESS` e Bronze/Silver/Gold usam `MERGE`.

## Estrutura

```text
airflow/dags/       DAGs independentes e helper mínimo
configs/            configuração Spark/Iceberg/MinIO
docs/               arquitetura, performance e operação
infra/              imagens de Spark, Airflow e gerador
scripts/            geração, validação e exemplos SQL
spark/jobs/         jobs PySpark por camada/capacidade
sql_ui/              interface local de consultas Spark SQL
tests/              smoke tests sem dependências extras
docker-compose.yml  plataforma local
```

## Recursos de Engenharia de Dados

- `MERGE INTO`, upsert e reprocessamento idempotente em Bronze, Silver e Gold.
- Schema evolution no helper compartilhado: novas colunas Raw viram `ALTER TABLE ADD COLUMNS` antes do merge.
- Hidden partitioning: `bucket(32, ss_ticket_number)`, `days(sold_date)` e `months(sold_date)`.
- Partition evolution opcional e marcada por propriedade de tabela.
- Time travel e inspeção de snapshots via [exemplos SQL](scripts/iceberg_examples.sql).
- Compactação para 512 MB, expiração com retenção mínima e remoção de órfãos (equivalente ao vacuum).
- Quality gates e métricas persistidas nos marts `ops`.
- Retry, logs, backfill e dependências explícitas no Airflow.

## Otimizações

AQE, coalescência adaptativa, skew join, predicate/partition/file pruning, partições de 128 MB e Parquet ZSTD estão configurados. O DAG de benchmark mede planos e tempos para sort-merge baseline, AQE+broadcast, leitura aquecida em cache, repartition e coalesce. Resultados ficam em `lakehouse.ops.performance_benchmarks`.

Não trate um resultado de notebook como regra universal: rode com `SF=10`, `100` e `300`, altere recursos do worker e compare medianas. Veja [docs/performance.md](docs/performance.md).

## Validação

```bash
python -m unittest discover -s tests -v
docker compose config --quiet
```

Com as imagens construídas, valide também os runtimes e a importação real das DAGs:

```bash
RUN_DOCKER_TESTS=1 python -m unittest discover -s tests -v
```

## Decisões e trade-offs

- Seis tabelas TPC-DS cobrem a jornada analítica de vendas em loja. Adicionar as outras 18 é mapeamento repetitivo; faça isso quando um novo mart ou query oficial exigir.
- Hadoop Catalog reduz serviços e falhas locais. Migre para REST/JDBC Catalog quando houver múltiplos engines gravando concorrentemente.
- O socket Docker permite ao Airflow iniciar o gerador e equivale a acesso root no host. É aceitável apenas no laboratório local; em produção use KubernetesPodOperator ou uma API de execução isolada.
- Dimensões são snapshots completos e a fato é incremental por hash. Em uma origem real, substitua Raw pelo CDC mantendo o mesmo contrato de batch e MERGE.

## Próximas evoluções

Adicione apenas quando houver um experimento concreto: REST Catalog multi-engine, streaming CDC, Prometheus/OpenTelemetry, mais tabelas/queries TPC-DS ou execução distribuída multi-host.
