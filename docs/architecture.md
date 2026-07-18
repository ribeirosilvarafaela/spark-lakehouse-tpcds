# Arquitetura técnica

## Fluxo e limites

```mermaid
sequenceDiagram
    participant A as Airflow
    participant G as TPC-DS Generator
    participant R as Raw volume
    participant S as Spark cluster
    participant I as Iceberg
    participant M as MinIO
    A->>G: batch_id, SF, shard
    G->>R: Parquet + manifest + _SUCCESS
    A->>S: bronze.py(batch_id)
    S->>R: read batch
    S->>I: MERGE Bronze
    I->>M: data + metadata files
    A->>S: silver.py(batch_id)
    S->>I: joins + MERGE Silver
    A->>S: gold.py(batch_id)
    S->>I: aggregates + MERGE Gold
    A->>S: quality.py(batch_id)
    S->>I: quality results / fail on violation
```

O volume `spark_lakehouse_data` é compartilhado porque Raw é filesystem local. O warehouse é object storage MinIO e só é acessado pelo `S3FileIO` do Iceberg. O driver Spark roda no scheduler Airflow; executores rodam nos workers standalone.

## Tabelas

| Camada | Tabela | Grão/chave | Partição oculta |
|---|---|---|---|
| Bronze | `store_sales` | ticket + item | bucket(32, ticket) |
| Bronze | `date_dim` | date_sk | sem partição |
| Bronze | `item` | item_sk | sem partição |
| Bronze | `customer` | customer_sk | sem partição |
| Bronze | `customer_address` | address_sk | sem partição |
| Bronze | `store` | store_sk | sem partição |
| Silver | `sales_enriched` | ticket + item | days(sold_date) |
| Gold | `daily_store_sales` | data + loja + categoria | months(sold_date) |
| Gold | `customer_value` | cliente | sem partição |
| Ops | `pipeline_metrics` | execução | days(recorded_at) |
| Ops | `data_quality_results` | check + execução | days(recorded_at) |
| Ops | `performance_benchmarks` | estratégia + execução | days(recorded_at) |

Iceberg traduz filtros nas colunas lógicas para partições físicas; consumidores não conhecem nomes de diretório. `days` favorece ingestão e filtros finos na Silver; `months` reduz metadados no mart diário. Bucket distribui a chave composta da fato e evita cardinalidade explosiva por data surrogate.

## Consistência e idempotência

- Raw só fica visível após `_SUCCESS`; a troca do diretório temporário é atômica no volume local.
- Cada camada usa a chave de negócio no `MERGE`, portanto retry e backfill atualizam ou inserem sem duplicar.
- Iceberg fornece commits atômicos e snapshots. Não há transação entre tabelas; o encadeamento Airflow e quality gate delimitam a publicação operacional.
- Novas colunas são adicionadas antes do merge. Remoção, rename e mudança incompatível exigem migração explícita para evitar perda silenciosa.

## Evoluções

Schema evolution é automática apenas para adição compatível. Partition evolution pode ser exercitada uma vez com:

```bash
docker compose exec airflow-scheduler spark-submit /opt/spark/jobs/maintenance.py --retention-days 7 --evolve-partition
```

Novos arquivos usam o novo spec; arquivos antigos continuam legíveis sem rewrite imediato. A compactação seguinte pode reescrever gradualmente.

## Segurança e produção

Credenciais padrão, HTTP, socket Docker e LocalExecutor são escolhas exclusivas do laboratório. Produção requer secret manager, TLS, autenticação, isolamento do executor, catálogo multi-writer e object storage durável. Esses componentes não foram simulados porque acrescentariam configuração sem demonstrar melhor Spark/Iceberg.

