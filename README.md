# AI-Powered Transaction Processing Pipeline

An asynchronous, containerized backend microservice pipeline designed to ingest, clean, enrich, and analyze financial transaction batches (CSVs). It utilizes FastAPI, PostgreSQL, Redis, Celery, Pandas, and the Google Gemini 1.5 Flash API to detect statistical/domain anomalies, classify missing categories, and generate spending narratives.

---

## 📖 Table of Contents
1. [Project Overview & Aim](#-project-overview--aim)
2. [Tech Stack](#%EF%B8%8F-tech-stack)
3. [System Architecture](#%EF%B8%8F-system-architecture)
4. [File Directory Structure](#-file-directory-structure)
5. [Prerequisites & Configuration](#-prerequisites--configuration)
6. [How to Run (Docker Compose)](#-how-to-run-docker-compose)
7. [API Endpoints Reference](#-api-endpoints-reference)
8. [Step-by-Step Beginner's Guide](#-step-by-step-beginners-guide)
9. [Testing & Verification](#-testing--verification)

---

## 🎯 Project Overview & Aim

In modern FinTech ecosystems, transaction data ingested from external gateways is often "dirty." Typical problems include:
* Malformed or inconsistent dates.
* Inconsistent currency casing and symbol prefix rules.
* Missing transaction categories.
* Duplicate entries.
* Statistical outliers (unusually high spend) and domain anomalies (e.g., USD payments to domestic-only brands like Swiggy, IRCTC, or Ola).

This pipeline provides a production-grade, containerized solution to:
1. **Ingest** raw CSV files via a non-blocking Web API.
2. **Clean & Normalize** dates, amounts, statuses, and currencies asynchronously.
3. **Detect Anomalies** using statistical medians and domain heuristics.
4. **Classify Categories** using Google Gemini 1.5 Flash with batch retries.
5. **Summarize Metrics & Narratives** using LLM-driven spending insights.

---

## ⚙️ Tech Stack

* **Web Framework**: FastAPI (Async)
* **Task Engine**: Celery + Redis
* **Data Processing**: Pandas & NumPy
* **Database**: PostgreSQL (SQLAlchemy 2.0 Async engine)
* **AI Model**: Google Gemini 1.5 Flash (`google-generativeai` SDK with `tenacity` exponential backoff)
* **Environment**: Docker & Docker Compose
* **Package Manager**: Pip (`requirements.txt`)

---

## 🖥️ System Architecture

```mermaid
sequenceDiagram
    autonumber
    actor Client as Client (Postman/Curl)
    participant API as FastAPI (Web Port 8000)
    participant DB as PostgreSQL (Port 5432)
    participant Redis as Redis (Port 6389)
    participant Worker as Celery Worker
    participant LLM as Gemini 1.5 Flash

    Client->>API: 1. POST /jobs/upload (CSV)
    API->>DB: 2. Create pending Job
    API->>Redis: 3. Dispatch Celery task
    API-->>Client: 4. Returns 202 Accepted (job_id)
    
    Worker->>Redis: 5. Fetch & execute task
    Worker->>Worker: 6. Clean data (Pandas)
    Worker->>Worker: 7. Run statistical & domain anomalies
    Worker->>LLM: 8. Classify categories in batches of 25
    Worker->>LLM: 9. Generate spending narrative
    Worker->>DB: 10. Persist transactions & aggregate summaries
    Worker->>DB: 11. Update Job status to COMPLETED

    Client->>API: 12. GET /jobs/{job_id}/status
    API->>DB: 13. Query status & metrics
    API-->>Client: 14. Return JSON (pending / processing / completed)

    Client->>API: 15. GET /jobs/{job_id}/results
    API->>DB: 16. Query transactions & narrative
    API-->>Client: 17. Return full cleaned JSON payload
```

---

## 📁 File Directory Structure

* **`main.py`**: FastAPI application entrypoint. Configures lifespan triggers, database bootstrap integrations, and global CORS/exception handlers.
* **`celery_worker.py`**: Initializes the Celery instance, linking the task worker with the Redis broker.
* **`requirements.txt`**: Python dependencies list.
* **`Dockerfile`**: Multi-stage build instruction containing execution contexts for both the FastAPI web API and Celery workers.
* **`docker-compose.yml`**: Multicontainer setup mapping PostgreSQL (`fintech_db`), Redis (`fintech_redis`), FastAPI (`fintech_api`), and Celery daemon (`fintech_worker`).
* **`api/`**: 
  * `routes.py`: Endpoint handlers for ingestion, polling, results retrieval, and list querying.
  * `schemas.py`: Pydantic serializing/deserializing models enforcing schema validation.
* **`core/`**:
  * `config.py`: Settings loader (Pydantic Settings) reading `.env`.
  * `database.py`: SQLAlchemy session lifecycle helpers.
  * `init_db.py`: Bootstraps tables asynchronously on startup.
  * `gemini.py`: Exponential backoff tenacity wrapper interacting with the Gemini API.
* **`models/`**:
  * `db_models.py`: Declarative SQLAlchemy mappings (`jobs`, `transactions`, `job_summaries`).
* **`tasks/`**:
  * `pipeline.py`: Core processing logic (normalizers, anomaly detectors, batch Gemini classifiers, narrative generator, Celery task entrypoint).
* **`verify_pipeline.py`**: Direct Python validation script evaluating Pandas cleaning & anomaly checks locally.

---

## 🔑 Prerequisites & Configuration

1. **Docker**: Make sure Docker Desktop is installed and running on your system.
2. **Google Gemini API Key**: Obtain a Gemini API Key from Google AI Studio.
3. **Environment Setup**:
   Create a `.env` file in the root directory (a draft is provided). Update your Gemini API key:
   ```env
   # Database Configuration
   DB_USER=postgres
   DB_PASSWORD=postgres_password
   DB_NAME=fintech_transactions
   DATABASE_URL=postgresql://postgres:postgres_password@db:5432/fintech_transactions

   # Redis Configuration
   REDIS_URL=redis://redis:6379/0

   # LLM Configuration
   GEMINI_API_KEY=your_actual_gemini_api_key_here
   ```

---

## 🚀 How to Run (Docker Compose)

Launch the entire containerized pipeline with a single command:
```bash
docker compose up --build
```
This commands boots:
1. `fintech_db` (PostgreSQL on port `5432` of host)
2. `fintech_redis` (Redis on port `6389` of host)
3. `fintech_api` (FastAPI Web App on port `8000` of host)
4. `fintech_worker` (Celery background worker)

Verify all components are running by navigating to `http://localhost:8000/docs` in your browser to view the interactive Swagger API documentation.

---

## 📡 API Endpoints Reference

### 1. Health Probe
* **Method & Path**: `GET /health`
* **Purpose**: Verify service health status.
* **Response Example**:
  ```json
  {
    "status": "healthy",
    "service": "transaction-pipeline-api"
  }
  ```

### 2. Ingest CSV File
* **Method & Path**: `POST /jobs/upload`
* **Payload**: `multipart/form-data` with key `file` (CSV file attachment).
* **CSV Columns Required**: Case-insensitive headers for `txn_id`, `date`, `merchant`, `amount`, `currency`, `status`, `category`, `account_id`, `notes`.
* **Behavior**: Immediately returns a `job_id` and enqueues the cleaning pipeline asynchronously.
* **Response (202 Accepted)**:
  ```json
  {
    "job_id": "8fa85c27-31de-441d-b8d4-6330b6911c47",
    "filename": "transactions.csv",
    "status": "pending",
    "message": "File uploaded successfully. Processing enqueued."
  }
  ```

### 3. Check Job Status
* **Method & Path**: `GET /jobs/{job_id}/status`
* **Purpose**: Poll current processing stage (`pending`, `processing`, `completed`, or `failed`).
* **Response (Job Completed)**:
  ```json
  {
    "job_id": "8fa85c27-31de-441d-b8d4-6330b6911c47",
    "status": "completed",
    "row_count_raw": 15,
    "row_count_clean": 14,
    "created_at": "2026-06-23T09:05:00",
    "completed_at": "2026-06-23T09:05:12",
    "summary_stats": {
      "total_spend_inr": 45000.0,
      "total_spend_usd": 680.5,
      "anomaly_count": 2,
      "risk_level": "medium"
    }
  }
  ```

### 4. Fetch Analysis Results
* **Method & Path**: `GET /jobs/{job_id}/results`
* **Purpose**: Retrieve final cleaned records, categorized listings, flagged anomalies, and the LLM executive report summary.
* **Response Example**:
  ```json
  {
    "job_id": "8fa85c27-31de-441d-b8d4-6330b6911c47",
    "filename": "transactions.csv",
    "narrative_summary": {
      "total_spend_by_currency": {
        "INR": 45000.0,
        "USD": 680.5
      },
      "top_merchants": ["Amazon", "Uber", "Swiggy"],
      "anomaly_count": 2,
      "narrative": "The spending pattern indicates moderate transaction activity... Anomalies were detected with Swiggy billing in USD.",
      "risk_level": "medium"
    },
    "category_breakdown": {
      "Food & Dining": 5200.0,
      "Travel": 15000.0,
      "Shopping": 25000.0
    },
    "anomalies": [
      {
        "txn_id": "TXN009",
        "date": "2026-06-20T12:00:00",
        "merchant": "Swiggy",
        "amount": 45.0,
        "currency": "USD",
        "account_id": "ACC100",
        "anomaly_reason": "Domain Anomaly: Domestic brand Swiggy billed in USD"
      }
    ],
    "cleaned_transactions": [
      {
        "txn_id": "TXN001",
        "date": "2026-06-20T08:30:00",
        "merchant": "Amazon",
        "amount": 150.0,
        "currency": "USD",
        "status": "COMPLETED",
        "category": "Shopping",
        "account_id": "ACC100",
        "notes": "Purchased office supplies"
      }
    ]
  }
  ```

### 5. List All Jobs
* **Method & Path**: `GET /jobs`
* **Query Parameters**: `status` (Optional filter: `pending` | `processing` | `completed` | `failed`)
* **Purpose**: Query list of historic execution runs sorted newest first.

---

## 🚦 Step-by-Step Beginner's Guide

This guide helps you test the backend application end-to-end using **Postman** or **cURL**:

### 1. Ingesting transactions.csv
To trigger a new job, upload your CSV file to the upload endpoint.

* **Using cURL**:
  ```bash
  curl -X POST -F "file=@transactions.csv" http://localhost:8000/jobs/upload
  ```
* **Using Postman**:
  1. Create a new request in Postman.
  2. Set the HTTP verb to **POST** and the URL to `http://localhost:8000/jobs/upload`.
  3. Go to the **Body** tab, select **form-data**.
  4. Create a key named `file`, change its type from *Text* to *File*, and upload the `transactions.csv` file from your desktop.
  5. Click **Send**.
  6. Copy the returned `"job_id"` from the JSON response.

### 2. Monitoring Job Status
Check processing updates using the job ID.

* **Using cURL**:
  ```bash
  curl http://localhost:8000/jobs/<JOB_ID>/status
  ```
  *(Replace `<JOB_ID>` with the actual ID returned from step 1)*
* **Using Postman**:
  1. Change the verb to **GET** and URL to `http://localhost:8000/jobs/<JOB_ID>/status`.
  2. Press **Send**.
  3. The status should progress from `pending` -> `processing` -> `completed`.

### 3. Fetching Enriched Analysis
Once the job status is `completed`, retrieve the granular outcomes.

* **Using cURL**:
  ```bash
  curl http://localhost:8000/jobs/<JOB_ID>/results
  ```
* **Using Postman**:
  1. Change the verb to **GET** and URL to `http://localhost:8000/jobs/<JOB_ID>/results`.
  2. Press **Send** to view the structured data containing anomalies, AI-categorizations, and executive narratives.

---

## 🧪 Testing & Verification

### Local Python Core Verification
You can dry-run the data cleaning and anomaly logic locally without running PostgreSQL, Redis, or Celery. Execute:
```bash
python verify_pipeline.py
```
This runs assertions on standard test cases in `transactions.csv` to ensure:
* Duplicate lines are removed correctly.
* Inconsistent dates are parsed to standard ISO format.
* Casing rules for status & currency are correct.
* Virtual transaction IDs are created for rows missing `txn_id`.
* Outliers & domain errors are flagged.
