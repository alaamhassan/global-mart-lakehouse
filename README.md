<div align="center">

# Global Mart Lakehouse

**An open-source data lakehouse on Kubernetes: SQL Server to Bronze, Silver and Gold Apache Iceberg tables on MinIO, catalogued in Hive Metastore.**

![Sprint](https://img.shields.io/badge/sprint%202-lakehouse%20complete-brightgreen)
![Kubernetes](https://img.shields.io/badge/Kubernetes-k3s-326CE5?logo=kubernetes&logoColor=white)
![MinIO](https://img.shields.io/badge/MinIO-S3--compatible-C72E49?logo=minio&logoColor=white)
![Iceberg](https://img.shields.io/badge/Apache%20Iceberg-1.12.0-2C9CDA)
![Spark](https://img.shields.io/badge/PySpark-3.5.5-E25A1C?logo=apachespark&logoColor=white)
![Hive](https://img.shields.io/badge/Hive%20Metastore-4.0.0-FDEE21?logo=apachehive&logoColor=black)

</div>

---

## Project Status

| Area | Status |
|---|---|
| Sprint 0: discovery and business modelling | ✅ Delivered |
| Sprint 1: Kubernetes infrastructure (`v0.1.0`) | ✅ Delivered |
| Sprint 2: Bronze, Silver and Gold layers for the Brazilian dataset | ✅ Delivered |
| Bangladesh MySQL, CSV and external sources | 📋 Planned |
| Orchestration, Trino, BI, governance, Helm | 📋 Planned |

## Why This Project Exists

**Global Mart** is a fictional retail company based in Brazil that is going global. To grow faster, it has acquired marts in other countries, starting with Bangladesh. Each mart was built independently, so each runs its own systems, formats, and definitions: SQL Server for Brazil, MySQL for Bangladesh, and supporting data in CSV exports.

The result is that leadership cannot see the whole business in one place. There is no common way to compare countries or to calculate company-wide figures, and cross-country reports have to be assembled by hand.

**Global Mart** needs one trusted data platform that brings the data of all its marts together so the company can operate and be analyzed as a single business. This repository builds that platform without depending on any cloud vendor.

It is built **foundation first**: a business-driven design (BEAM* events and a conceptual model) comes before the technology, and the platform starts with reliable storage, a metadata catalog, and automation, before data and compute are added.

The goal is that leadership can answer cross-country questions, such as how each country is performing and how products, customers, and channels compare, from one consistent source instead of separate systems.

## What Is Built Today

| Component | Kubernetes object | Details |
|---|---|---|
| **MinIO** | StatefulSet + headless Service | S3-compatible object storage, pinned image, 50Gi PVC, API `:9000`, console `:9090`, readiness/liveness probes |
| **MySQL 8.0** | StatefulSet + headless Service | Metastore backend, 10Gi PVC, `fsGroup` set for volume permissions, probes, CPU/memory requests and limits |
| **Hive Metastore 4.0.0** | Deployment + ClusterIP Service | Metastore-only (no HiveServer2, HDFS, or YARN), Thrift on `:9083`, schema created by an init container |
| **Custom Hive image** | `docker/hive-metastore/Dockerfile` | Extends `apache/hive:4.0.0` with the MySQL JDBC driver (8.3.0), S3A libraries and `envsubst` |
| **Configuration** | ConfigMaps | `storage-env` (shared names and ports) and `hive-site-config` (templated `hive-site.xml`) |
| **Secrets** | Kubernetes Secrets | MySQL and MinIO credentials, kept out of Git |
| **SQL Server source** | StatefulSet + headless Service | SQL Server 2022 (Developer edition) in the `datasets` namespace, 2Gi PVC, 2 CPU / 2Gi memory, SA password from a Secret |
| **Ingestion** | Python + PyIceberg | SQL Server to Bronze Iceberg tables |
| **Apache Spark (PySpark 3.5.5)** | Local mode, outside the cluster | Builds and verifies the Silver and Gold layers |
| **Apache Iceberg** | Table format | Bronze, Silver and Gold tables, catalogued in Hive Metastore |
| **RBAC** | ServiceAccount, Role, RoleBinding | `lakehouse-viewer`, limited to get/list on pods and services in `storage` |
| **Smoke test** | Job | Verifies DNS and TCP reachability of MySQL and MinIO |
| **Automation** | Bash scripts | Idempotent bootstrap with readiness waits and smoke test, plus a teardown script |

## Engineering Highlights

- **Right workload type for the job:** stateful services (MinIO, MySQL) run as **StatefulSets** with **headless Services** for stable DNS identities. Hive Metastore, which is stateless, is a Deployment.
- **Durable by design:** data lives on PersistentVolumeClaims (`local-path` storage class), so it outlives pod restarts.
- **Credentials stay out of config and Git:** the Hive config is a **template** (`hive-site.xml.template`). The init container injects the database username and password from a Secret using `envsubst`, so credentials are never stored in the ConfigMap. Secret manifests are excluded by `.gitignore`.
- **Metastore-only Hive:** Hive runs purely as a shared metadata service that Spark uses today and Trino or Flink can reuse later. Metadata lives in MySQL, and table data lives in MinIO, so each concern is decoupled.
- **Self-initialising schema:** an init container runs `schematool --initOrUpgradeSchema` before the metastore starts.
- **Health and resource management:** readiness and liveness probes on every service, and resource requests/limits on MySQL and Hive.
- **Config over hard-coding:** the smoke test builds service FQDNs from the `storage-env` ConfigMap instead of hard-coded names.
- **Safe, repeatable automation:** scripts use `set -euo pipefail` and `kubectl apply`, so re-running them is safe. The bootstrap script waits for pods to become ready, then runs the smoke test and prints the job logs on failure.

![Architecture after Sprint 2, with Spark implemented](docs/images/phase1-architecture.svg)

### Bootstrap flow

```mermaid
flowchart LR
    A[Load names from<br/>.storage.env] --> B[Apply storage-env<br/>ConfigMap]
    B --> C[Apply secrets<br/>MinIO + MySQL]
    C --> D[Apply Hive Metastore<br/>config, service, deployment]
    D --> E[Apply MinIO<br/>service + StatefulSet]
    E --> F[Apply MySQL<br/>service + StatefulSet]
    F --> G{Wait until pods<br/>are Ready}
    G --> H[Run smoke-test Job<br/>DNS + TCP checks]
    H -->|pass| I[✅ Platform ready]
    H -->|fail| J[❌ Print job logs, exit 1]
```

### Hive Metastore startup

```mermaid
sequenceDiagram
    participant K as Kubernetes
    participant I as Init container
    participant DB as MySQL
    participant H as Hive Metastore
    K->>I: Start with credentials from Secret
    I->>I: envsubst renders hive-site.xml
    I->>DB: schematool --initOrUpgradeSchema
    DB-->>I: Schema ready
    I-->>K: Init complete
    K->>H: Start metastore (Thrift :9083)
    K->>H: Readiness and liveness checks on port 9083
```

## Architecture

```mermaid
flowchart LR
    S[(SQL Server 2022<br/>BrazilianECommerce)] -->|Python + PyIceberg| B[Bronze<br/>raw Iceberg tables]
    B -->|PySpark| SI[Silver<br/>cleaned]
    SI -->|PySpark| G[Gold<br/>dimensions and facts]
    B & SI & G --- M[(MinIO<br/>Parquet + metadata files)]
    B & SI & G -.- H[Hive Metastore<br/>Iceberg catalog]
    H --- DB[(MySQL)]
```

MinIO, MySQL, Hive Metastore and SQL Server run on k3s. The pipeline scripts run outside the cluster and reach the services through port-forwarding.

## Source Database and Bronze Ingestion

The first source is the **Brazilian e-commerce** dataset, hosted in a SQL Server instance on the same cluster. Its tables are loaded into MinIO as **Iceberg tables backed by Parquet files** (the Bronze/raw layer).

```mermaid
flowchart LR
    A[(SQL Server 2022<br/>BrazilianECommerce<br/>StatefulSet, namespace: datasets)] -->|"Python ingestion<br/>pymssql + SQLAlchemy"| B[PyArrow tables]
    B -->|PyIceberg| C[(MinIO<br/>Bronze Iceberg tables)]
    C -.- H[Hive Metastore<br/>catalog]
```

| Piece | State |
|---|---|
| SQL Server StatefulSet, Service, namespace, env ConfigMap | Built; see Getting Started for the deploy commands |
| Python ingestion of nine tables | Built; replaces the earlier PolyBase export approach |
| Bronze profiling | Built, with saved output |
| Loading the dataset into SQL Server | Not yet automated or documented |

[`ingest-mssql-to-minio.py`](src/bronze/ingest-mssql-to-minio.py) copies nine source tables into `bronze.*` Iceberg tables and adds `_ingested_at` and `_source_table` columns.

- `olist_orders` loads **incrementally**, appending rows with an `order_purchase_timestamp` later than the current maximum.
- The other eight tables are fully overwritten on each run.

[`profile-table-before-cleaning.py`](src/silver/profile-table-before-cleaning.py) profiles schema, grain, nulls, categories and ranges before any cleaning rule is written.

## The Pipeline

### Silver: cleaning

[`build-silver.py`](src/silver/build-silver.py) is configuration-driven: each table declares the transformations it needs.

| Table | Rules |
|---|---|
| customers, sellers | Zip prefixes padded to 5 characters, city names trimmed and lowercased |
| orders | Estimated delivery cast to a date |
| order items, payments | Numeric types enforced, money as `decimal(10,2)` |
| reviews | One row per `(review_id, order_id)`, keeping the latest answer |
| geolocation | Exact coordinate repeats removed, then one averaged point per zip prefix |
| products | English category joined in, missing categories set to `unknown` |

Profiling at Bronze drove these rules. For example, geolocation had 981,148 rows beyond one per zip prefix, and reviews had 814 beyond one per `review_id`.

### Gold: dimensional model

[`build-gold.py`](src/gold/build-gold.py) produces:

| Table | Grain |
|---|---|
| `fact_order_items` | `order_id`, `order_item_id` |
| `fact_order_payments` | `order_id`, `payment_sequential` |
| `fact_order_reviews` | `review_id`, `order_id` |
| `dim_customers` | `customer_id` |
| `dim_products` | `product_id` |
| `dim_sellers` | `seller_id` |
| `dim_geolocation` | zip code prefix |
| `dim_date` | calendar day |

## Data Quality

The verification scripts stop on a failed assertion. The saved runs show every check passing.

- **Silver:** non-negative prices and freight, review scores from 1 to 5, no null categories, 5-character zip prefixes, standardised city names, and expected grain.
- **Gold:** fact row counts match Silver, price and freight totals match Silver, and fact and date keys are unique.

Evidence: [Bronze profile](docs/phase-02-lakehouse/proofs/bronze/bronze-profile.txt) · [Silver checks](docs/phase-02-lakehouse/proofs/silver/verify-silver.txt) · [Gold checks](docs/phase-02-lakehouse/proofs/gold/verify-gold.txt)

## Sample Results

Top product categories by item value including freight (BRL), across all order statuses:

| Category | Value | Items |
|---|---:|---:|
| health_beauty | 1,441,248.07 | 9,670 |
| watches_gifts | 1,305,541.61 | 5,991 |
| bed_bath_table | 1,241,681.72 | 11,115 |
| sports_leisure | 1,156,656.48 | 8,641 |
| computers_accessories | 1,059,272.40 | 7,827 |

Credit card is the largest payment type by value (about BRL 12.5M), averaging 3.5 installments.

## Iceberg Features Demonstrated

[`demo-iceberg-features.py`](src/gold/demo-iceberg-features.py) uses a test row in `dim_sellers` to show:

- **MERGE (upsert):** the first merge inserts, the second updates the same row.
- **Time travel:** the earlier snapshot returns 3,095 rows, the current table 3,096.
- **Snapshot history:** append, overwrite and delete operations are recorded. The test row is deleted at the end.

[Saved output](docs/phase-02-lakehouse/proofs/iceberg/iceberg_demo.txt)

## Table Format and Packaging

**Apache Iceberg (implemented).** Bronze, Silver and Gold are Iceberg tables with Parquet data files in MinIO, using Hive Metastore as the catalog. This brings atomic commits, snapshots and time travel. It was deliberately deferred from Sprint 1 and added in Sprint 2.

**Helm (planned).** Deployment still uses plain YAML manifests and scripts. The next stage is to move the components into Helm charts, so installs become versioned, parameterised (image tags, storage sizes, credentials via values) and repeatable across environments.

```mermaid
flowchart LR
    subgraph Now["Built"]
        N1[Plain YAML manifests] --> N2[bootstrap_storage.sh]
        S[Spark] --> I[Iceberg tables]
        I --> M[(MinIO + Hive Metastore)]
    end
    subgraph Next["Planned"]
        P1[Helm charts<br/>+ values per environment]
        T[Trino]
    end
    N2 -.->|replaced by| P1
    T -.-> I
```

## Business Data Model

Requirements were captured with **BEAM\*** (Business Event Analysis and Modeling) workshops in Sprint 0. Six business events were identified and designed to share **conformed dimensions**, which guide the Gold layer.

```mermaid
flowchart TB
    subgraph Events["Business events (facts)"]
        E1[Sales Transactions]
        E2[Inventory Updates]
        E3[Customer Interactions]
        E4[Marketing Campaigns]
        E5[Financial Transactions]
        E6[Shipping & Delivery]
    end
    subgraph Dims["Conformed dimensions"]
        D1[Date]
        D2[Customer]
        D3[Product]
        D4[Location]
        D5[Employee / Salesperson]
        D6[Channel]
    end
    E1 & E2 & E3 & E4 & E5 & E6 --> D1
    E1 & E3 & E5 & E6 --> D2
    E1 & E2 & E3 --> D3
    E1 & E2 & E4 & E5 & E6 --> D4
    E1 & E2 & E3 & E5 & E6 --> D5
    E3 & E4 --> D6
```

> The diagram is a simplified view of the Sprint 0 conceptual model, not the implemented schema. So far Gold covers the sales side of this model (orders, payments, reviews) for Brazil.

| Event | Event type | Grain |
|---|---|---|
| Sales Transactions | Discrete | One row per product purchase per order |
| Inventory Updates | Recurring | One row per product adjustment per warehouse |
| Customer Interactions | Evolving | One row per customer interaction |
| Marketing Campaigns | Evolving | One row per campaign event |
| Financial Transactions | Discrete | One row per financial entry |
| Shipping & Delivery | Accumulating | One row per shipment event |

**Planned data sources:** Brazilian and Bangladesh e-commerce databases, CRM/product/store/POS CSV exports, and external datasets (Mexico import/export trade data, Retail Transactions, Global Superstore).

## Documentation Highlights

Before writing any infrastructure code, the project was documented the way a real data team would: discovery first, architecture second, implementation third. Each stage has its own document in [`docs/`](docs/).

<table>
  <tr>
    <td align="center"><a href="docs/phase-00-discovery/BEAM_Workshop_Canvas.pdf"><img src="docs/images/previews-norm/beam-canvas-1.png" width="420" alt="BEAM canvas for Sales Transactions"></a><br><sub>BEAM* canvas: Sales Transactions</sub></td>
    <td align="center"><a href="docs/phase-00-discovery/Sprint0_Documentation.pdf"><img src="docs/images/previews-norm/conceptual-model-12.png" width="420" alt="Conceptual model with conformed dimensions"></a><br><sub>Conceptual model with conformed dimensions</sub></td>
  </tr>
  <tr>
    <td align="center"><a href="docs/phase-00-discovery/Sprint0_Documentation.pdf"><img src="docs/images/previews-norm/stakeholders-03.png" width="420" alt="Stakeholder register"></a><br><sub>Stakeholder register</sub></td>
    <td align="center"><a href="docs/phase-01-infrastructure/Sprint1_Documentation.pdf"><img src="docs/images/previews-norm/architecture-layers-4.png" width="420" alt="Sprint 1 architecture layers"></a><br><sub>Sprint 1: architecture layers</sub></td>
  </tr>
  <tr>
    <td colspan="2" align="center"><a href="docs/phase-00-discovery/Business_Events_Tables.xlsx"><img src="docs/images/previews-norm/event-tables-sales-transaction.png" width="860" alt="Example data table for the Sales Transaction event"></a><br><sub>Example data for the Sales Transaction event: tagged columns and edge cases (typical, different, repeat, missing, new/high)</sub></td>
  </tr>
  <tr>
    <td colspan="2" align="center"><a href="docs/phase-00-discovery/Business_Events_Tables.xlsx"><img src="docs/images/previews-norm/event-dimension-matrix.png" width="860" alt="Event by dimension matrix"></a><br><sub>Event-by-dimension matrix: shared dimensions across the six events</sub></td>
  </tr>
</table>

<sub>Click any preview to open the full document.</sub>

### Sprint 0: Discovery

- **Stakeholder register:** six stakeholders (sponsor, product owner, data analyst, marketing manager, customer, compliance officer) with influence/interest ratings and an engagement strategy for each.
- **Business events:** six events documented with the 7Ws (who, what, when, where, why, how, how many), event type, and fact granularity.
- **Conceptual model:** the six event fact tables connected through shared (conformed) dimensions: Date, Customer, Product, Location, Channel, Employee, and Salesperson.
- **Data source assessment:** nine datasets evaluated across the same five criteria:

| Criterion | What was assessed |
|---|---|
| Ingestion | Source type (SQL Server, MySQL, CSV, JSON, Python), frequency, batch vs near real-time |
| Data quality | Required quality level and the transformations each source needs |
| Storage | Initial volume and yearly growth (for example Brazilian e-commerce at roughly 333 MB, growing about 20% a year) |
| Processing | Batch vs real-time, and performance expectations |
| Reporting and security | User roles, access levels, and security requirements per source |

### BEAM\* workshop outputs

- **Six BEAM\* canvases**, one per business event, filled in by the standard canvas sections (When, How, Who, How Many, Where, What, Why). Each measure is classified as fully additive, semi-additive, or non-additive.
- **7Ws documentation sheets** with an initial data example for each event and its planned future use (for example predictive sales analysis, market basket analysis, customer sentiment analysis).
- **Example data tables** (one sheet per event) where every column is tagged as a who, what, when, where, why, or how-many element, with its unit (for example BRL/৳ or retail units). The sample rows deliberately include edge cases (typical, different, repeat, missing, and new/high-value) to expose data quality rules early.
- **Event-by-dimension matrix:** which dimensions each event uses, with counts per dimension. It shows where dimensions are shared across events (the conformed dimensions) and gives each event a priority sequence.

### Sprint 1: Architecture and tooling

- **Target architecture:** Source → Ingestion → Raw (Bronze) → Clean (Silver) → Curated (Gold), with an explicit status for each layer.
- **Architecture principles:** separation of concerns, schema-on-read, incremental evolution, and reproducibility.
- **Tooling decisions with trade-offs:** MinIO over a relational database and HDFS, Parquet as the file format, MySQL as the metastore backend, and Iceberg/Delta deliberately deferred.
- **Scope control:** clear in-scope and out-of-scope lists, a definition of done, and a risks, trade-offs, and deferred-items table.

## Repository Structure

```text
global-mart-lakehouse/
├── datasets/          # SQL Server manifests and scripts
├── docker/            # Custom Hive Metastore image
├── docs/              # Sprint documents, images, proofs
├── infrastructure/    # MinIO, MySQL, Hive manifests and scripts
├── rbac/              # Read-only role and permission test
├── src/
│   ├── bronze/        # Ingestion
│   ├── silver/        # Profiling, cleaning, verification
│   └── gold/          # Modelling, verification, Iceberg demo
└── requirements.txt
```

## Getting Started

### Prerequisites

- Linux with Docker and single-node k3s
- Python 3, Java (for Spark 3.5) and the MinIO client `mc`
- At least 2 CPUs and 2Gi memory free for SQL Server, plus the other services
- The Olist Brazilian e-commerce data already loaded into a `BrazilianECommerce` database. This repository does not automate that load.

### 1. Build the Hive image

```bash
docker build -t globalmart/hive-metastore:4.0.0-mysql-s3a docker/hive-metastore
docker save globalmart/hive-metastore:4.0.0-mysql-s3a | sudo k3s ctr images import -
```

### 2. Create namespaces and secrets

```bash
kubectl apply -f infrastructure/manifests/base/namespaces.yaml
kubectl apply -f datasets/manifests/base/dataset-namespace.yaml
```

The bootstrap script expects git-ignored files `.mysql-secret.yaml` and `.minio-secret.yaml` in `infrastructure/manifests/secrets/`. They define:

| Secret | Namespace | Keys |
|---|---|---|
| `mysql-secret` | `storage` | `MYSQL_ROOT_PASSWORD`, `MYSQL_USERNAME`, `MYSQL_DATABASE` |
| `minio-secret` | `storage` | `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD` |
| `brazilian-mssql-secret` | `datasets` | `MSSQL_SA_PASSWORD` |

### 3. Deploy

```bash
mkdir -p infrastructure/scripts/storage/env
printf 'MYSQL_APP=mysql-hms\nMINIO_APP=minio\n' > infrastructure/scripts/storage/env/.storage.env
bash infrastructure/scripts/storage/bootstrap_storage.sh

kubectl -n datasets create secret generic brazilian-mssql-secret \
  --from-literal=MSSQL_SA_PASSWORD='<password>'
kubectl apply -f datasets/manifests/base/datasets-env.yaml
kubectl apply -f datasets/manifests/storage/brazilian/mssql-headless.yaml
kubectl apply -f datasets/manifests/storage/brazilian/datasets-mssql.yaml
```

### 4. Port-forward (each in its own terminal)

```bash
kubectl -n storage port-forward svc/minio-service 9000:9000
kubectl -n storage port-forward svc/hive-metastore-service 9083:9083
kubectl -n datasets port-forward pod/datasets-mssql-0 1433:1433
```

### 5. Prepare the environment

Create a `.env` file in the repository root containing `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD` and `MSSQL_SA_PASSWORD`. Then:

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
mc alias set local http://localhost:9000 '<user>' '<password>'
mc mb --ignore-existing local/globalmart-lakehouse
```

### 6. Run the pipeline

```bash
python src/bronze/ingest-mssql-to-minio.py
python src/silver/profile-table-before-cleaning.py
python src/silver/build-silver.py
python src/silver/verify-silver.py
python src/gold/build-gold.py
python src/gold/verify-gold.py
python src/gold/demo-iceberg-features.py   # optional, writes and removes a test row
```

## Known Limitations

- **No orchestration:** scripts are run by hand, in order.
- **One source so far:** only the Brazilian dataset is ingested.
- **Source loading** the data load is not automated.
- **Security:** the metastore connects to MySQL as root.
- **Single node, single replica:** no high availability.

## Roadmap

- [x] Sprint 0: discovery and business modelling
- [x] Sprint 1: infrastructure foundation
- [x] Sprint 2: Iceberg lakehouse with Bronze, Silver and Gold
- [ ] Automated source loading and orchestration
- [ ] CDC or `updated_at`-based incremental loads with MERGE
- [ ] More sources, starting with Bangladesh
- [ ] Trino and BI dashboards
- [ ] Helm packaging and governance

## Documentation

| Document | Purpose |
|---|---|
| [Sprint 0](docs/phase-00-discovery/Sprint0_Documentation.pdf) | Stakeholders, business events, conceptual model, sources |
| [BEAM* canvases](docs/phase-00-discovery/BEAM_Workshop_Canvas.pdf) | One canvas per business event |
| [Business events](docs/phase-00-discovery/Business_Events_Documentation.pdf) | 7Ws for each event |
| [Event tables](docs/phase-00-discovery/Business_Events_Tables.xlsx) | Example data and event-by-dimension matrix |
| [Sprint 1](docs/phase-01-infrastructure/Sprint1_Documentation.pdf) | Architecture and tooling decisions |
| [Design](docs/phase-01-infrastructure/DESIGN.md) · [Release notes](docs/phase-01-infrastructure/RELEASE_NOTES_v0.1.0.md) | Sprint 1 scope and release |
| [Sprint 2](docs/phase-02-lakehouse/Sprint2Documentation.pdf) | Lakehouse layers |