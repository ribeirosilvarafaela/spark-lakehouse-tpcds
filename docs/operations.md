# Operação local

## Estado e recuperação

`postgres-data`, `minio-data` e `spark_lakehouse_data` são volumes persistentes. `docker compose down` preserva dados; `docker compose down -v` apaga todo o laboratório e deve ser usado apenas para reset explícito.

Retries são seguros por causa de `_SUCCESS` e MERGE. Se um job falhar, corrija a causa e limpe/reexecute a task no Airflow. Não remova manualmente arquivos do bucket: metadados Iceberg apontam para eles.

## Manutenção Iceberg

O DAG semanal executa, para as tabelas existentes:

1. `rewrite_data_files` mirando 512 MB;
2. `expire_snapshots` preservando pelo menos os dois últimos e sete dias por padrão;
3. `remove_orphan_files`, o vacuum do Iceberg, com o mesmo cutoff.

Retenção menor que três dias é recusada pelo job para proteger arquivos em voo. Expirar snapshots encerra a capacidade de time travel anterior ao cutoff.

## Observabilidade

Airflow contém logs e status de orchestration; Spark UI contém estágios e shuffle; MinIO mostra objetos. Métricas duráveis ficam em:

- `lakehouse.ops.pipeline_metrics`
- `lakehouse.ops.data_quality_results`
- `lakehouse.ops.performance_benchmarks`

## Falhas comuns

- Gerador não inicia: confirme `docker compose --profile tools build` e acesso do scheduler a `/var/run/docker.sock`.
- Worker sem memória: reduza SF ou aumente `SPARK_WORKER_MEMORY` e memória do Docker Desktop.
- `NoSuchTable`: execute a cadeia desde o gerador; manutenção ignora tabelas ainda inexistentes.
- Falha S3: confirme saúde do MinIO, bucket `warehouse` e credenciais iguais no `.env`.
- Porta ocupada: altere somente o lado esquerdo do mapeamento no Compose.

