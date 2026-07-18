# Estratégia de performance

## Método

Use pelo menos `SF=10` para ensaio funcional e `SF=100+` para pressão real. Faça três a cinco repetições, descarte a primeira quando medir cache/JIT, registre recursos do worker e compare medianas. O job salva tempo, linhas e plano físico; não afirma causalidade só pelo tempo.

## Experimentos implementados

| Estratégia | Mudança isolada | O que observar no plano/UI |
|---|---|---|
| `baseline_sort_merge` | AQE off, broadcast off, 200 shuffles | SortMergeJoin, shuffle read/write |
| `aqe_broadcast` | AQE on, broadcast explícito, 64 shuffles | BroadcastHashJoin, coalesced partitions |
| `cached_warm_read` | resultado persistido e materializado | InMemoryTableScan, ganho na segunda ação |
| `repartition_64` | shuffle por sold_date_sk | Exchange hashpartitioning, distribuição uniforme |
| `coalesce_8` | redução estreita de partições | ausência de shuffle, risco de tarefas grandes |

Execute o DAG `spark_benchmark` depois da primeira carga. Consulte:

```sql
SELECT strategy, rows, elapsed_seconds, recorded_at
FROM lakehouse.ops.performance_benchmarks
ORDER BY recorded_at DESC;
```

## Otimizações permanentes

- `spark.sql.adaptive.enabled=true`: adapta joins e partições após estatísticas de runtime.
- `spark.sql.files.maxPartitionBytes=128 MB`: tamanho de leitura inicial; ajuste conforme CPU, memória e storage.
- `write.parquet.compression-codec=zstd`: melhor compressão com custo de CPU maior que Snappy.
- Broadcast apenas para `date_dim`, `store` e `customer_address`; `item` depende do experimento e do SF.
- Partições Iceberg permitem partition pruning; estatísticas de arquivos habilitam file pruning; Parquet fornece predicate pushdown.
- Compactação mira 512 MB para reduzir small files sem criar tarefas excessivamente longas.

## Diagnóstico

Na UI Spark compare duração, input, shuffle spill, skew e tamanho das tarefas. Se broadcast causar OOM, remova o hint antes de aumentar memória. Se poucas tarefas dominarem o estágio, verifique skew antes de aumentar indiscriminadamente `shuffle.partitions`. Cache só vale quando o mesmo DataFrame é reutilizado; o pipeline normal não mantém cache entre jobs.

