# Real-Time Customer Support Intelligence Platform

Capstone project for **SDAIA Academy's Modern Data Engineering for AI Systems** course.

This project implements an end-to-end customer support intelligence pipeline using a Kaggle support-ticket dataset. The pipeline ingests support tickets, validates event schemas, stores curated data in Delta Lakehouse layers, builds a RAG retrieval pipeline over solved tickets, runs quality checks, executes an Airflow DAG, and emits lineage events.

---

## Project Objective

The goal is to demonstrate how modern data engineering concepts support AI systems. The project converts raw customer-support tickets into a curated knowledge base that can be used by a RAG pipeline to retrieve relevant previous resolutions for new support questions.

---

## Dataset

- **Source:** Kaggle
- **Dataset:** `suraj520/customer-support-ticket-dataset`
- **Records processed:** 8,469
- **Domain:** Customer support tickets

The Gold knowledge base excludes direct customer identifiers and uses only support-related fields required for retrieval.

---

## Architecture

```text
Kaggle Dataset
    ↓
Partition-aware ingestion + schema validation
    ↓
Delta Lakehouse
    ├── Bronze: validated raw events
    ├── Silver: cleaned and standardized tickets
    └── Gold: solved-ticket knowledge base
    ↓
RAG Pipeline
    ├── Chunking
    ├── Embeddings
    ├── Vector search
    ├── BM25 keyword search
    ├── Reciprocal Rank Fusion
    └── Cross-encoder reranking
    ↓
Quality Gate + Airflow Orchestration + OpenLineage Events
```

---

## Deliverables Implemented

| Deliverable | Requirement | Implementation |
|---|---|---|
| 1 — Ingestion | Kafka producer/consumer + schema validation | Partition-aware Kafka-style mock with consumer group offsets and strict Pydantic validation |
| 2 — Delta Lakehouse | Bronze/Silver/Gold + MERGE + schema enforcement | Real Delta tables using `deltalake`, Delta MERGE/UPSERT, schema enforcement check, and time travel |
| 3 — RAG Pipeline | Chunking + embeddings + vector index + hybrid search + reranking | Sentence Transformers, cosine vector search, BM25, Reciprocal Rank Fusion, and CrossEncoder reranking |
| 4 — Orchestration | Airflow DAG | Real Apache Airflow DAG executed using `dag.test()` in an isolated virtual environment |
| 5 — Quality + Lineage | Great Expectations + OpenLineage | Persisted quality suite/report and OpenLineage-compatible JSONL lineage events |

---

## Execution Results

| Metric | Value |
|---|---:|
| Dataset records | 8,469 |
| Produced events | 8,469 |
| Valid events | 8,469 |
| Invalid events | 0 |
| Bronze records | 8,469 |
| Silver records after MERGE | 8,470 |
| Gold knowledge documents | 2,771 |
| RAG chunks | 4,829 |
| BM25 indexed documents | 4,803 |
| Embedding shape | 4,829 × 384 |
| Quality expectations passed | 9 / 9 |
| OpenLineage events | 10 |
| Airflow DAG status | completed |

---

## Key Implementation Details

### Ingestion

The ingestion layer uses a partition-aware Kafka-style mock to represent important Kafka concepts:

- topic partitions
- routing by message key
- consumer group ID
- committed offsets per partition
- event metadata written with each message

The schema is enforced using Pydantic with:

- `ConfigDict(extra="forbid")`
- required fields
- `field_validator` checks for `ticket_priority` and `ticket_channel`

### Delta Lakehouse

The Lakehouse is implemented using real Delta tables with the `deltalake` library:

- Bronze table stores validated raw events.
- Silver table standardizes priority, status, channel, and support context.
- Gold table stores solved-ticket knowledge documents for RAG.

The project also includes:

- Delta schema enforcement check
- Delta MERGE/UPSERT using `DeltaTable.merge()`
- Time travel read using `version=0`

### RAG Pipeline

The RAG pipeline is built over the Gold Delta table and includes:

- overlapping text chunking
- dense embeddings using `all-MiniLM-L6-v2`
- vector retrieval using cosine similarity
- keyword retrieval using BM25
- hybrid retrieval using Reciprocal Rank Fusion
- reranking using `cross-encoder/ms-marco-MiniLM-L-6-v2`

### Airflow Orchestration

Airflow is installed in an isolated virtual environment inside Colab to avoid dependency conflicts. The DAG is executed with:

```python
dag.test()
```

The DAG includes:

- `PythonOperator`
- `BranchPythonOperator`
- quality-based branching to Gold or quarantine path
- a DAG run report saved under `outputs/orchestration/`

### Quality and Lineage

The quality gate initializes a Great Expectations context and writes a project quality suite and validation report. The lineage layer uses `openlineage-python` objects to create START and COMPLETE events for major pipeline stages and persists them as JSONL.

---

## Repository Structure

```text
customer_support_intelligence_platform/
├── README.md
├── requirements.txt
├── capstone_colab_real_tools_v2.ipynb
├── dags/
│   └── customer_support_real_airflow_dag.py
└── outputs/
    ├── ingestion/
    ├── delta/
    ├── rag/
    ├── quality/
    ├── lineage/
    ├── orchestration/
    └── final_project_summary.json
```

---

## How to Run

1. Open the notebook in **Google Colab**.
2. Start with a clean runtime.
3. Run all cells from top to bottom.
4. Download or commit the generated artifacts:
   - `README.md`
   - `requirements.txt`
   - `dags/`
   - `outputs/`

---

## Notes

- The project was executed in Google Colab.
- Airflow is installed and tested in an isolated virtual environment to avoid Colab dependency conflicts.
- Delta Lakehouse functionality is implemented with `deltalake`.
- OpenLineage-compatible events are persisted as JSONL artifacts for local inspection.
