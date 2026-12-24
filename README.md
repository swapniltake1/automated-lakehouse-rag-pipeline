# Automated Lakehouse RAG Pipeline (BFSI)

An end-to-end, cloud-native Retrieval-Augmented Generation (RAG) pipeline built on Azure using the Medallion Architecture. It automatically ingests live Banking, Financial Services, and Insurance (BFSI) news from NewsAPI, processes incremental updates using MD5 content hashing in Azure Databricks, persists vector embeddings to ADLS Gen2, and serves cited answers through a Streamlit web app hosted on Azure App Service.

## Architecture

```mermaid
flowchart LR
    subgraph Source
        A[NewsAPI REST Endpoint<br/>BFSI / Banking / RBI]
    end

    subgraph Orchestration & Ingestion
        B[Azure Data Factory<br/>pl_ingest_newsapi_bronze]
    end

    subgraph Storage["ADLS Gen2 (lakehouseragstg)"]
        C[(Bronze Container<br/>raw_incoming/newsapi/yyyy/MM/dd)]
        D[(Silver Container<br/>bfsi_news_chunks Delta Table)]
        E[(Gold Container<br/>chroma_bfsi_rag_backup.zip)]
    end

    subgraph Compute["Azure Databricks (Unity Catalog)"]
        F[01_silver_md5_chunk_delta<br/>Flatten JSON • MD5 Hash • Chunk • Delta Merge]
        G[02_gold_embeddings_vector<br/>all-MiniLM-L6-v2 • ChromaDB Upsert • Zip Backup]
    end

    subgraph Serving
        H[Azure App Service<br/>Streamlit + Gemini 2.5 Flash]
    end

    A -->|X-Api-Key REST GET| B
    B -->|Copy Activity| C
    B -->|Databricks Job Activity| F
    C -->|External Location| F
    F -->|Incremental MERGE| D
    D --> G
    G -->|Persist Snapshot| E
    E -->|Download on Startup| H
```

## Key Engineering Decisions

- **Metadata-Free Incremental Ingestion (MD5 Hashing):** Each article is assigned a deterministic `doc_id` (`md5(url)`) and a `content_hash` (`md5(title + description + content)`). The Silver Delta table uses `MERGE` so unchanged articles are skipped and only new or edited content is re-processed.
- **Unity Catalog External Locations:** Databricks reads and writes to ADLS Gen2 (`abfss://`) directly through Unity Catalog Storage Credentials and External Locations rather than embedding Service Principal secrets inside notebooks.
- **Text Cleaning & Overlapping Chunking:** Raw NewsAPI payloads are stripped of truncation markers (`[+N chars]`) and whitespace artifacts, then split into 150-word chunks with a 30-word overlap (`chunk_id = md5(doc_id + "_" + chunk_index)`).
- **SQLite-Safe Vector Persistence:** Because ChromaDB relies on SQLite, writing directly to `abfss://` causes file-locking issues. The Gold notebook builds and upserts embeddings on local driver storage (`/tmp/chroma_bfsi_rag`), archives the directory into a zip file, and uploads it to the `gold` container for the web app to pull on startup.
- **Zero-Cost Embeddings:** Uses `sentence-transformers` (`all-MiniLM-L6-v2`) locally inside the Databricks job and Streamlit app to avoid external embedding API quotas during ingestion and querying.

## Tech Stack

| Layer | Technology |
| :--- | :--- |
| **Ingestion & Orchestration** | Azure Data Factory (REST Linked Service, SecureString Parameters, Databricks Job Activity) |
| **Storage & Governance** | Azure Data Lake Storage Gen2 (ADLS Gen2), Unity Catalog External Locations |
| **Processing & Lakehouse** | Azure Databricks, PySpark, Delta Lake |
| **Embeddings & Vector Store** | `sentence-transformers` (`all-MiniLM-L6-v2`), ChromaDB |
| **LLM & Serving** | Google Gemini (`gemini-2.5-flash`), Streamlit, Azure App Service (Linux, Python 3.11) |

## Repository Structure

```text
automated-lakehouse-rag-pipeline/
├── app/
│   ├── rag_engine.py               # Downloads ChromaDB snapshot, runs retrieval & Gemini prompt
│   └── streamlit_app.py            # Web UI with expandable source citations
├── notebooks/
│   ├── 01_silver_md5_chunk_delta.py   # JSON flattening, MD5 hashing, chunking, Delta MERGE
│   └── 02_gold_embeddings_vector.py   # Embedding generation, ChromaDB upsert, ADLS zip backup
├── requirements.txt
├── .gitignore
└── README.md
```

## Pipeline Flow

1. **Bronze Layer (ADF):**
   - `pl_ingest_newsapi_bronze` queries `https://newsapi.org/v2/everything` filtered for BFSI terms (`banking OR fintech OR RBI`).
   - API credentials are passed via the `X-Api-Key` header using an ADF `SecureString` pipeline parameter.
   - Raw JSON lands partitioned by date under `bronze/raw_incoming/newsapi/yyyy/MM/dd/`.
2. **Silver Layer (Databricks):**
   - `01_silver_md5_chunk_delta` flattens the nested `articles` array, deduplicates on `(doc_id, content_hash)`, cleans text, and chunks into overlapping passages.
   - Merges incrementally into the Delta table at `abfss://silver@lakehouseragstg.dfs.core.windows.net/bfsi_news_chunks/`.
3. **Gold Layer (Databricks):**
   - `02_gold_embeddings_vector` reads Silver chunks, encodes them with `all-MiniLM-L6-v2`, upserts into ChromaDB keyed by `chunk_id`, and writes `chroma_bfsi_rag_backup.zip` to the `gold` container.
4. **Serving Layer (Azure App Service):**
   - On startup, `app/rag_engine.py` downloads and extracts the latest ChromaDB archive from ADLS Gen2 using `azure-storage-blob`.
   - User queries retrieve the top-3 matching chunks and pass them to `gemini-2.5-flash` with inline citation instructions (`[1]`, `[2]`, `[3]`).

## Local Setup & Deployment

### Run Locally

1. Clone the repository and install dependencies:
   ```bash
   git clone https://github.com/swapniltake1/automated-lakehouse-rag-pipeline.git
   cd automated-lakehouse-rag-pipeline
   pip install -r requirements.txt
   ```
2. Create a `.env` file in the root directory:
   ```env
   GEMINI_API_KEY=your_gemini_api_key
   AZURE_STORAGE_CONNECTION_STRING=your_adls_connection_string
   CHROMA_PATH=./chroma_bfsi_rag
   ```
3. Start the Streamlit app:
   ```bash
   streamlit run app/streamlit_app.py
   ```

### Azure App Service Deployment

- **Runtime:** Python 3.11 (Linux, Basic `B1` recommended for `sentence-transformers` memory).
- **App Settings:** Configure `GEMINI_API_KEY`, `AZURE_STORAGE_CONNECTION_STRING`, and `CHROMA_PATH=/home/site/wwwroot/chroma_bfsi_rag`.
- **Startup Command:**
  ```bash
  streamlit run app/streamlit_app.py --server.port 8000 --server.address 0.0.0.0
  ```

## Security Notes

- NewsAPI keys, Gemini API keys, and ADLS connection strings are excluded via `.gitignore` and injected at runtime through ADF `SecureString` parameters and Azure App Service environment variables.
- If running Databricks jobs interactively, install `chromadb` and `sentence-transformers` as **cluster/job libraries** rather than using notebook `%pip` magic commands to avoid unnecessary Python restarts.

## Author

**Swapnil Take**  
- GitHub: [github.com/swapniltake1](https://github.com/swapniltake1)  
- LinkedIn: [linkedin.com/in/swapniltake1](https://www.linkedin.com/in/swapniltake1/)