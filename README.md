# Automated Lakehouse RAG Pipeline for BFSI

An end-to-end Azure data engineering and Retrieval-Augmented Generation (RAG) solution that ingests Banking, Financial Services and Insurance (BFSI) news, incrementally processes it through a Medallion Lakehouse, builds a persistent vector index, and serves grounded answers with source citations.

The project combines **Azure Data Factory, Azure Databricks, PySpark, Auto Loader, Delta Lake, ADLS Gen2, ChromaDB, Sentence Transformers, Google Gemini and Streamlit**.

> **Current implementation:** The repository contains an ADF NewsAPI ingestion pipeline, two Databricks notebooks orchestrated by a Databricks Asset Bundle job, and a Streamlit RAG application that loads the Gold ChromaDB snapshot from ADLS Gen2.

---

## Table of Contents

- [Solution Overview](#solution-overview)
- [Architecture](#architecture)
- [End-to-End Workflow](#end-to-end-workflow)
- [Lakehouse Design](#lakehouse-design)
- [Incremental Processing Strategy](#incremental-processing-strategy)
- [RAG Retrieval and Answer Generation](#rag-retrieval-and-answer-generation)
- [Technology Stack](#technology-stack)
- [Repository Structure](#repository-structure)
- [Configuration](#configuration)
- [Run the Application Locally](#run-the-application-locally)
- [Azure Deployment](#azure-deployment)
- [Databricks Job Deployment](#databricks-job-deployment)
- [Operational Considerations](#operational-considerations)
- [Security](#security)
- [Future Enhancements](#future-enhancements)
- [Author](#author)

## Solution Overview

The pipeline automates the journey from raw BFSI news to an interactive, citation-aware research assistant.

1. **Ingest:** Azure Data Factory calls the NewsAPI REST endpoint and writes JSON files to the ADLS Gen2 Bronze landing area.
2. **Process:** Azure Databricks Auto Loader discovers newly arrived JSON files, flattens the article payload, cleans the text, creates overlapping chunks, and incrementally merges them into a Silver Delta table.
3. **Enrich:** A Databricks job generates vector embeddings for new or changed chunks and upserts them into ChromaDB.
4. **Publish:** The ChromaDB persistent store is packaged as a ZIP snapshot and published to the ADLS Gen2 Gold container.
5. **Serve:** The Streamlit application restores the vector-store snapshot, retrieves relevant passages for a question, and uses Gemini to generate an answer with inline source references.

## Architecture

```mermaid
flowchart TB
    N[NewsAPI REST API<br/>BFSI news query]
    ADF[Azure Data Factory<br/>pl_ingest_newsapi_bronze]
    B[(ADLS Gen2<br/>Bronze: raw JSON)]
    S[Databricks Silver Notebook<br/>Auto Loader • Clean • Chunk]
    D[(ADLS Gen2<br/>Silver: Delta Lake)]
    G[Databricks Gold Notebook<br/>Sentence Transformers • ChromaDB]
    V[(ADLS Gen2<br/>Gold: ChromaDB ZIP snapshot)]
    APP[Azure App Service<br/>Streamlit application]
    R[Retriever<br/>Top-k similarity search]
    L[Google Gemini 2.5 Flash<br/>Grounded response]
    U[User]

    N -->|REST GET| ADF
    ADF -->|Copy activity| B
    ADF -->|Databricks job activity| S
    B -->|Auto Loader| S
    S -->|Incremental Delta MERGE| D
    D --> G
    G -->|Persist snapshot| V
    V -->|Download on startup| APP
    U --> APP
    APP --> R
    R -->|Relevant passages + metadata| L
    L -->|Answer with citations| APP
    APP --> U
```

## End-to-End Workflow

### 1. Bronze — API ingestion with Azure Data Factory

The ADF pipeline `pl_ingest_newsapi_bronze`:

- Calls the NewsAPI `/v2/everything` endpoint using a REST linked service.
- Queries English-language BFSI news using the configured search expression: `banking OR fintech OR RBI`.
- Requests the latest published articles, with a configured page size of 20.
- Passes the NewsAPI key through the pipeline parameter `p_newsapi_key` and the `X-Api-Key` request header.
- Writes JSON payloads to a date-partitioned Bronze landing path:

```text
bronze/
└── raw_incoming/
    └── newsapi/
        └── yyyy/
            └── MM/
                └── dd/
                    └── bfsi_news_HHmmss.json
```

The ADF pipeline invokes the Databricks job after the copy activity succeeds.

### 2. Silver — Incremental processing with Databricks and Delta Lake

Notebook: `notebooks/01_silver_md5_chunk_delta.ipynb`

The Silver notebook uses **Spark Auto Loader** (`cloudFiles`) to discover newly landed JSON files. It uses an explicit NewsAPI schema rather than repeatedly inferring the nested JSON structure.

Processing steps:

- Explodes the nested `articles` array into individual article records.
- Selects source, author, title, description, content, URL and publication timestamp.
- Filters records without an article URL.
- Builds normalized article text and removes NewsAPI truncation markers such as `[+N chars]`.
- Creates deterministic identifiers and content fingerprints:
  - `doc_id = md5(url)`
  - `content_hash = md5(full_text)`
  - `chunk_id = md5(doc_id + "_" + chunk_index)`
- Splits text into **150-word chunks with a 30-word overlap** using native Spark SQL functions.
- Uses `foreachBatch` and Delta Lake `MERGE` to deduplicate and upsert records.
- Runs with the `availableNow=True` trigger, processing newly available files and then stopping.

Silver Delta table:

```text
abfss://silver@lakehouseragstg.dfs.core.windows.net/bfsi_news_chunks/
```

Checkpoint:

```text
abfss://silver@lakehouseragstg.dfs.core.windows.net/_checkpoints/bfsi_news_chunks/
```

### 3. Gold — Embeddings and vector-store publishing

Notebook: `notebooks/02_gold_embeddings_vector.ipynb`

The Gold notebook:

1. Reads the Silver Delta table and selects the article chunk and source metadata.
2. Loads the `all-MiniLM-L6-v2` Sentence Transformers model.
3. Restores the previous ChromaDB snapshot from ADLS Gen2 when available.
4. Compares existing ChromaDB metadata with the incoming `content_hash` values.
5. Embeds only new or changed chunks.
6. Upserts vectors into the `bfsi_news_rag` ChromaDB collection using deterministic `chunk_id` values.
7. Packages the local persistent ChromaDB directory into a ZIP archive and publishes it to ADLS Gen2.

Gold snapshot:

```text
abfss://gold@lakehouseragstg.dfs.core.windows.net/chroma_bfsi_rag_backup.zip
```

ChromaDB is kept on local driver storage while being updated because its persistent SQLite-backed files should not be treated as a directly writable remote ADLS filesystem. The ZIP snapshot provides a portable artifact for the serving application.

### 4. Serving — Retrieval-Augmented Generation

Application files:

- `app/rag_engine.py`
- `app/streamlit_app.py`

At application startup, the RAG engine:

- Downloads the latest ChromaDB ZIP snapshot from the ADLS Gen2 Gold container when an Azure Storage connection string is configured.
- Extracts the snapshot to the configured local ChromaDB path.
- Loads the `all-MiniLM-L6-v2` embedding model.
- Opens the `bfsi_news_rag` collection.
- Initializes the Google GenAI client.

When a user submits a question:

1. The query is converted into an embedding.
2. ChromaDB performs similarity search and returns the **top 3** matching chunks by default.
3. Retrieved text and metadata (title, publisher, publication date and URL) are assembled into the LLM context.
4. Gemini `gemini-2.5-flash` generates an answer using the retrieved context and inline citation markers such as `[1]`, `[2]` and `[3]`.
5. The Streamlit UI displays the answer and expandable source passages with links to the original articles.

The prompt instructs the model to use only the supplied context and to state when the context does not contain the answer.

## Lakehouse Design

| Layer | Storage / component | Responsibility |
|---|---|---|
| **Bronze** | ADLS Gen2 JSON files | Immutable-style raw API landing area, partitioned by ingestion date |
| **Silver** | Delta Lake table | Flattened, cleaned, deduplicated and chunked article content |
| **Gold** | ChromaDB ZIP snapshot in ADLS Gen2 | Persisted vector index for semantic retrieval |
| **Serving** | Streamlit + Gemini | Query interface, retrieval, grounded answer generation and citations |

## Incremental Processing Strategy

The implementation uses deterministic keys and content fingerprints to reduce unnecessary processing:

| Field | Derivation | Purpose |
|---|---|---|
| `doc_id` | MD5 of article URL | Stable article identity |
| `content_hash` | MD5 of combined article text | Detects content changes |
| `chunk_id` | MD5 of document ID and chunk index | Stable vector/chunk identity |

The Silver layer uses Delta `MERGE` to insert new chunks and update matched chunks when the content hash changes. The Gold layer compares stored ChromaDB metadata with incoming content hashes and embeds only new or changed chunk IDs.

This design makes repeated ingestion runs more efficient than rebuilding the complete vector index on every run.

## RAG Retrieval and Answer Generation

| Component | Implementation |
|---|---|
| Embedding model | `sentence-transformers/all-MiniLM-L6-v2` |
| Vector database | ChromaDB persistent collection: `bfsi_news_rag` |
| Retrieval | Similarity search, top 3 chunks |
| LLM | Google Gemini `gemini-2.5-flash` |
| Grounding | Retrieved article chunks passed as the answer context |
| Citations | Inline numbered references linked to article metadata |
| UI | Streamlit |

## Technology Stack

| Area | Technologies |
|---|---|
| API ingestion and orchestration | Azure Data Factory, REST linked service, Copy Activity |
| Cloud storage | Azure Data Lake Storage Gen2 |
| Processing | Azure Databricks, PySpark, Spark Auto Loader |
| Lakehouse | Medallion Architecture, Delta Lake, Delta MERGE |
| Job orchestration | Databricks Workflows / Jobs, Databricks Asset Bundles |
| Embeddings | Sentence Transformers, `all-MiniLM-L6-v2` |
| Vector database | ChromaDB |
| Generative AI | Google GenAI SDK, Gemini 2.5 Flash |
| Application | Python, Streamlit |
| Runtime configuration | Environment variables, python-dotenv |

## Repository Structure

```text
automated-lakehouse-rag-pipeline/
├── app/
│   ├── rag_engine.py
│   └── streamlit_app.py
├── notebooks/
│   ├── 01_silver_md5_chunk_delta.ipynb
│   └── 02_gold_embeddings_vector.ipynb
├── pipeline/
│   ├── pl_ingest_newsapi_bronze.json
│   └── pl_ingest_bronze_docs.json
├── linkedService/
│   ├── ls_adls_gen2_rag.json
│   ├── ls_azure_databricks_rag.json
│   └── ls_rest_newsapi.json
├── factory/
│   └── adf-for-rag-pipelines.json
├── resources/
│   └── lakehouse_rag_medallion_job.job.yml
├── databricks.yml
├── dataset/
├── requirements.txt
├── .env.example
├── .gitignore
└── README.md
```

## Configuration

The application reads configuration from environment variables. Create a local `.env` file (do not commit it) with the following values:

```env
GEMINI_API_KEY=your_gemini_api_key
AZURE_STORAGE_CONNECTION_STRING=your_storage_connection_string
CHROMA_PATH=./chroma_bfsi_rag
```

| Variable | Required | Description |
|---|---|---|
| `GEMINI_API_KEY` | Yes, for answer generation | Google Gemini API key |
| `AZURE_STORAGE_CONNECTION_STRING` | Required to load the cloud snapshot | ADLS Gen2 / Blob-compatible storage connection string |
| `CHROMA_PATH` | No | Local directory for the persistent ChromaDB database; defaults to the App Service path in the application |

For local testing without Azure storage access, the application skips the snapshot download and opens the ChromaDB directory at `CHROMA_PATH`. A populated local ChromaDB collection is therefore needed for meaningful retrieval.

## Run the Application Locally

### Prerequisites

- Python 3.11 recommended
- Access to a populated ChromaDB snapshot or local ChromaDB collection
- Google Gemini API key
- Azure Storage connection string if loading the snapshot from ADLS Gen2

### Installation

```bash
git clone https://github.com/swapniltake1/automated-lakehouse-rag-pipeline.git
cd automated-lakehouse-rag-pipeline

python -m venv .venv
```

Activate the virtual environment:

**Windows PowerShell**
```powershell
.venv\Scripts\Activate.ps1
```

**macOS / Linux**
```bash
source .venv/bin/activate
```

Install dependencies and configure environment variables:

```bash
pip install -r requirements.txt
```

Create the `.env` file using the configuration example above, then launch Streamlit:

```bash
streamlit run app/streamlit_app.py
```

Open the local URL printed by Streamlit (typically `http://localhost:8501`).

## Azure Deployment

### Azure resources

The implementation expects the following resources to be configured:

- Azure Data Factory with the REST, ADLS Gen2 and Azure Databricks linked services and datasets.
- ADLS Gen2 storage account with `bronze`, `silver` and `gold` containers.
- Azure Databricks workspace with access to the storage locations and the required compute libraries.
- A Databricks job matching the job ID referenced by the ADF pipeline.
- Azure App Service running Linux with a Python 3.11 runtime.

### Azure App Service settings

Configure the following application settings in App Service:

```text
GEMINI_API_KEY=<your Gemini API key>
AZURE_STORAGE_CONNECTION_STRING=<your storage connection string>
CHROMA_PATH=/home/site/wwwroot/chroma_bfsi_rag
```

Configured startup command:

```bash
streamlit run app/streamlit_app.py --server.port 8000 --server.address 0.0.0.0
```

The app downloads and extracts the Gold ChromaDB snapshot during module initialization. Ensure the App Service identity/configuration has the required storage access and that the selected service plan has sufficient memory and disk space for the embedding model and vector database.

## Databricks Job Deployment

The repository includes a Databricks Asset Bundle configuration:

- Bundle: `lakehouse_rag_pipeline`
- Target: `dev`
- Job resource: `lakehouse_rag_medallion_job`
- Task order: Silver processing followed by Gold embeddings/vector publishing
- Maximum concurrent runs: `1`

With the Databricks CLI installed and authenticated to the target workspace:

```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
```

Review the deployed job and ensure the ADF Databricks Job Activity references the correct job ID in the target environment. The ADF pipeline currently contains a configured job ID; update it when deploying to a different workspace.

## Operational Considerations

- **Auto Loader checkpoint:** Keep the checkpoint location persistent between runs. Resetting it can cause previously processed files to be discovered again.
- **Delta merge semantics:** The current merge is keyed by `chunk_id` and updates matched rows when `content_hash` changes. Validate behavior when article text changes enough to produce a different number of chunks.
- **Vector index lifecycle:** The current Gold notebook upserts new or changed chunk IDs. If an article changes its chunk count or is removed from the source, consider implementing stale-vector deletion so obsolete chunks do not remain in ChromaDB.
- **Driver memory:** The Gold notebook collects Silver rows to the driver before embedding. Monitor dataset growth and move to batched reads/embedding/upserts as volume increases.
- **Snapshot consistency:** Publish the ZIP only after the ChromaDB write has completed. For larger deployments, consider versioned snapshots and atomic promotion of the active snapshot.
- **Application startup:** The current RAG engine downloads the vector snapshot and loads the embedding model at import/startup time. Plan for startup latency and App Service memory/disk constraints.
- **API limits:** Account for NewsAPI quotas, result limits and the configured ingestion page size.

## Security

- Never commit `.env`, API keys, storage connection strings, service principal credentials or other secrets.
- Store production secrets in Azure Key Vault or an equivalent managed secret store and reference them through secure ADF parameters / linked-service configuration and App Service settings.
- Prefer managed identity and least-privilege RBAC for Azure resource access wherever supported.
- Restrict access to raw news data and vector snapshots according to the environment's governance requirements.
- Rotate any credential that may have been committed or exposed, and remove it from repository history where appropriate. Adding a file to `.gitignore` does not remove an already tracked file or invalidate an exposed credential.

## Future Enhancements

- Add stale-chunk deletion and reconciliation between Silver and ChromaDB.
- Replace driver-wide `collect()` with scalable batched embedding and vector upserts.
- Add automated tests for parsing, chunking, hashing, retrieval and citation formatting.
- Add monitoring, structured logging, retry policies and pipeline-level data quality checks.
- Add evaluation for retrieval relevance, groundedness and citation correctness.
- Introduce versioned vector snapshots with rollback support.
- Expand source coverage beyond the current NewsAPI BFSI query.

## Author

**Swapnil Take**

- GitHub: [swapniltake1](https://github.com/swapniltake1)
- LinkedIn: [Swapnil Take](https://www.linkedin.com/in/swapniltake1/)
