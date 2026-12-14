<h1 align="center">📈 Tesouro Direto Data Pipeline</h1>

<p align="center">
  <b>Pipeline de dados ponta a ponta com ingestão incremental via Kafka, data lake no Amazon S3 e arquitetura Medallion com Apache Spark.</b><br>
  Projeto final do Bootcamp <i>Engenheiro(a) de Dados</i> — XP Educação
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Python-3.9-3776AB?logo=python&logoColor=white">
  <img src="https://img.shields.io/badge/Apache%20Spark-3.5-E25A1C?logo=apachespark&logoColor=white">
  <img src="https://img.shields.io/badge/Apache%20Kafka-Confluent%207.0-231F20?logo=apachekafka&logoColor=white">
  <img src="https://img.shields.io/badge/PostgreSQL-13-336791?logo=postgresql&logoColor=white">
  <img src="https://img.shields.io/badge/Amazon%20S3-Data%20Lake-569A31?logo=amazons3&logoColor=white">
  <img src="https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white">
  <img src="https://img.shields.io/badge/Parquet-particionado-50ABF1?logo=apacheparquet&logoColor=white">
</p>

---

## 🎯 Em 30 segundos

| Tópico | Resumo |
|---|---|
| **Problema** | Disponibilizar o histórico de preços e taxas dos títulos do Tesouro Direto (desde 2004) num data lake confiável, pronto para análise. |
| **Solução** | Postgres → **Kafka Connect** (CDC por timestamp) → **S3** (landing JSON) → **Spark SQL** (bronze com esquema validado, silver e gold, em Parquet particionado e também no Postgres). |
| **Escala** | 47.586 registros · 2 tópicos Kafka · 50 objetos JSON na landing · 45 agregados na gold. |
| **Resultado** | Contagens batem em todas as camadas (Postgres = offsets Kafka = landing = bronze = silver), sem perda nem duplicidade. |

<p align="center"><img src="docs/img/arquitetura.svg" alt="Arquitetura do pipeline" width="100%"></p>

## 📊 O que os dados mostram

<p align="center"><img src="docs/img/gold_taxa_media_anual.png" alt="Taxa média de compra por ano" width="100%"></p>

A camada **gold** permite ver, em uma consulta, o ciclo de juros no Brasil: as taxas caíram até o piso de 2020 (Prefixado ≈ 4,8% a.a. e IPCA+ ≈ 3,2% a.a. real) e voltaram a subir. Em 2026, o Prefixado paga em média **13,8% a.a.** e o IPCA+ **7,8% a.a. acima da inflação**, o maior juro real médio desde 2006.

## 🧱 Arquitetura Medallion

| Camada | Onde | Formato | O que acontece |
|---|---|---|---|
| 📥 **Landing** | `raw-data/{ipca,pre}/kafka/` | JSON (Kafka Connect S3 Sink) | Dado bruto, exatamente como saiu do tópico, em lotes de 1.000 mensagens (`flush.size`). |
| 🥉 **Bronze** | `bronze/{ipca,pre}/` + `public.bronze_tesouro_*` | Parquet | Carregada com **Spark SQL** (`CREATE TEMPORARY VIEW … USING json`, `FAILFAST`), com o **esquema validado** contra um contrato `StructType`; sem transformação. |
| 🥈 **Silver** | `processed-data/{ipca,pre}/silver/` + `public.silver_tesouro_*` | Parquet `partitionBy(ano_base)` | Tipagem, conversão de epoch ms para data, nomes padronizados, nulos tratados, deduplicação pela chave de negócio (título + vencimento + data base). |
| 🥇 **Gold** | `analytics/tesouro/gold/` + `public.gold_tesouro_*` | Parquet `partitionBy(tipo_titulo)` | Métricas por título e ano: médias, mínimos e máximos de taxa e preço unitário, além da quantidade de vencimentos. |

<details>
<summary><b>Trecho do Spark SQL (silver → gold)</b></summary>

```sql
SELECT tipo_titulo, ano_base,
       COUNT(*)                         AS total_registros,
       COUNT(DISTINCT data_vencimento)  AS qtd_vencimentos,
       ROUND(AVG(taxa_compra), 4)       AS media_taxa_compra,
       ROUND(AVG(pu_compra), 2)         AS media_pu_compra,
       ROUND(MIN(taxa_compra), 4)       AS min_taxa_compra,
       ROUND(MAX(taxa_compra), 4)       AS max_taxa_compra
FROM silver_tesouro
GROUP BY tipo_titulo, ano_base
```
</details>

## ✅ Qualidade dos dados: reconciliação entre camadas

| Título | Postgres | Offset Kafka | Landing (S3) | Bronze | Silver | Gold (anos) |
|---|---:|---:|---:|---:|---:|---:|
| Tesouro IPCA+ | 19.176 | 19.176 | 19.176 | 19.176 | 19.176 | 22 |
| Tesouro Prefixado | 28.410 | 28.410 | 28.410 | 28.410 | 28.410 | 23 |

Logs que comprovam cada etapa estão em [`evidencias/`](evidencias/).

## 🖼️ Evidências

<table>
<tr>
<td width="50%"><b>Landing no S3</b>: JSON do Kafka Connect<br><img src="docs/img/s3_landing.jpg"></td>
<td width="50%"><b>Silver no S3</b>: Parquet particionado por ano<br><img src="docs/img/s3_silver_particionado.jpg"></td>
</tr>
<tr>
<td><b>Gold no S3</b>: particionada por título<br><img src="docs/img/s3_gold_particionado.jpg"></td>
<td><b>PostgreSQL</b>: origem, bronze, silver e gold<br><img src="docs/img/postgres_tabelas.jpg"></td>
</tr>
<tr>
<td><b>Spark SQL</b>: bronze com validação de esquema<br><img src="docs/img/spark_bronze.jpg"></td>
<td><b>Bronze em Parquet</b> no S3<br><img src="docs/img/s3_bronze_parquet.jpg"></td>
</tr>
<tr>
<td><b>Spark SQL</b>: camada silver<br><img src="docs/img/spark_silver.jpg"></td>
<td><b>Spark SQL</b>: camada gold<br><img src="docs/img/spark_gold.jpg"></td>
</tr>
</table>

## 🧠 Decisões técnicas

- **CDC por timestamp em vez de carga completa**: o JDBC Source lê só as linhas com `dt_update` maior que o último offset salvo. Novas cargas no Postgres entram no lake sem reprocessar o histórico.
- **Avro + Schema Registry no tópico, JSON no lake**: o contrato de schema fica no barramento, e a landing continua legível para auditoria.
- **`flush.size=1000` com `rotate.schedule.interval.ms`**: o padrão do enunciado (2) gerava cerca de 24 mil arquivos pequenos. Com 1.000, ficam 50 objetos de ~200 KB e nenhum registro preso no buffer.
- **Deduplicação pela chave de negócio, não pela linha inteira**: `dt_update` muda a cada carga, então `DISTINCT` sozinho não elimina recargas.
- **Particionamento por coluna de filtro real**: `ano_base` na silver (consultas temporais) e `tipo_titulo` na gold (consultas por produto), para permitir *partition pruning*.
- **Contrato de esquema na bronze**: se um campo ou tipo divergir do contrato, o pipeline falha logo na entrada (*fail fast*), em vez de propagar o erro para a silver e a gold.
- **Acesso ao S3 controlado**: bucket policy concedendo ao usuário IAM do pipeline apenas `s3:Get/Put/Delete/ListBucket` nos buckets do projeto, com Block Public Access e SSE-S3 (AES256) ativos.
- **Gold também no PostgreSQL**: o S3 atende o lake e o Postgres atende BI e consultas SQL rápidas.
- **Segredos fora do código**: credenciais AWS só em `.env_kafka_connect` (ignorado pelo git) e lidas via `env_file` e `python-dotenv`. A chave pertence a um usuário IAM dedicado ao projeto.

## 🎓 O que este projeto exercita do bootcamp

| Módulo | Conceitos aplicados aqui |
|---|---|
| **1 · Introdução à Engenharia de Dados** | Ciclo de vida do dado, fontes abertas (CKAN), papel do engenheiro na cadeia ingestão → consumo. |
| **2 · Pipeline de Dados** | ETL/ELT, ingestão incremental, orquestração por contêineres (Docker Compose), Python e pandas para extração. |
| **3 · Big Data e Data Lake** | Data lake em object storage (S3), formatos colunares (Parquet), particionamento, Spark DataFrame e Spark SQL, arquitetura Medallion. |
| **4 · Fluxo Contínuo de Dados** | Kafka (broker, tópico, partição, offset, ZooKeeper), Kafka Connect source/sink, Schema Registry, micro-lotes e entrega ao lake. |

## 🚀 Como executar

> Pré-requisitos: Docker (ou Colima), Python 3.9+, Java 17 e uma conta AWS com dois buckets S3.

```bash
# 1. Credenciais (nunca versionadas)
cp .env.example .env_kafka_connect   # preencha com a sua chave IAM

# 2. Infra: Postgres + ZooKeeper, Kafka, Schema Registry, Kafka Connect, ksqlDB e REST Proxy
docker compose -f docker/postgres/docker-compose.yaml up -d
docker compose -f docker/docker-compose.yaml up -d --build

# 3. Ambiente Python e JARs do S3A
python -m venv .venv && source .venv/bin/activate && pip install -r requirements.txt
./scripts/baixar_jars.sh

# 4. Ingestão no Postgres e registro dos conectores
jupyter nbconvert --execute --to notebook --inplace notebooks/01_ingestao_postgres.ipynb
./scripts/registrar_conectores.sh

# 5. Medallion com Spark (landing → bronze → silver → gold)
jupyter nbconvert --execute --to notebook --inplace notebooks/02_etl_spark_medallion.ipynb
```

Ajuste os nomes dos buckets em `connectors/sink/*.config` e no notebook 02.

## 📁 Estrutura

```
├── connectors/          # configs dos conectores (JDBC Source e S3 Sink)
├── docker/              # docker-compose (Kafka stack + Postgres) e imagem custom do Connect
├── notebooks/
│   ├── 01_ingestao_postgres.ipynb      # CSV do Tesouro → PostgreSQL
│   └── 02_etl_spark_medallion.ipynb    # S3 landing → bronze → silver → gold (Spark SQL)
├── scripts/             # registro de conectores e download de JARs
├── evidencias/          # logs de execução (status, tópicos, S3, Postgres)
└── docs/img/            # arquitetura, gráfico e prints
```

## 🔭 Próximos passos

- Orquestrar as etapas com **Airflow** (DAG: ingestão → verificação de offsets → Spark).
- Trocar o batch por **Spark Structured Streaming** lendo direto do Kafka (arquitetura Kappa).
- Formato de tabela **Delta Lake / Iceberg** para *upserts* e *time travel*.
- Testes de qualidade com **Great Expectations** entre as camadas.

---

<p align="center">Feito por <b>Marcos Prochnow</b> · <a href="https://github.com/MarcosProchnow">GitHub</a></p>
