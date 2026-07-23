# Automated End-to-End ETL Pipeline: E-Commerce Orders

Proyek ini mengimplementasikan data pipeline ETL (Extract, Transform, Load) otomatis berskala mini untuk membersihkan, memvalidasi, dan merekap data transaksi harian e-commerce. Sistem ini diorkestrasi menggunakan arsitektur modern berbasis kontainer untuk menjamin keandalan data (*data trustworthiness*).

## 🧰 Tech Stack & Tools
- **Language:** Python
- **Data Manipulation:** Pandas & NumPy
- **Orchestration:** Apache Airflow (DAG Concepts)
- **Environment:** Docker & Docker Compose (WSL2 Backend)
- **Database Concept:** SQL / SQLite (Airflow Metadata Storage)

## 🏗️ Architecture Diagram
Berikut adalah aliran data dan arsitektur komponen dalam pipeline ini:

![Architecture Diagram](architecture_diagram.png)

## 🔄 ETL Flow & DAG Stages
Pipeline berjalan secara sekuensial dengan urutan sebagai berikut:
1. **Extract:** Membaca data mentah dari sample data `dags/raw_orders.csv`.
2. **Transform:** Melakukan deduplikasi, pembersihan harga negatif, imputasi nilai kosong (*missing values*), standardisasi teks, dan *feature engineering* (kategori harga).
3. **Validate:** Bertindak sebagai *Quality Gate* untuk memastikan tidak ada data kotor (null/duplikat) yang lolos.
4. **Load & Report:** Menyimpan data bersih ke `orders_clean.csv` dan membuat agregasi performa bisnis di `summary_report.csv`.

## 📸 Project Delivery Screenshots

### 1. Airflow UI (DAG Success)
Semua task dari `start` hingga `end` telah dieksekusi dengan sukses (Status: Green/Success):

![Airflow Success](screenshot_airflow.png)

### 2. Local Python Script Execution
Uji coba script `etl_pipeline.py` secara independen melalui terminal lokal:

![Terminal Success](screenshot_terminal.png)

## 📁 Repository Structure
```text
airflow_hanson_day3/
├── dags/
│   ├── etl_ecommerce_dag.py
│   ├── orchestrator.py
│   └── raw_orders.csv         <- Sample Data Mentah
├── architecture_diagram.png   <- Diagram Arsitektur
├── docker-compose.yaml
├── etl_design.md              <- Dokumen Desain Lengkap
├── etl_pipeline.py            <- Script Python Utama
├── orders_clean.csv           <- Output Data Bersih
├── summary_report.csv         <- Output Ringkasan Eksekutif
└── README.md
```

## 🚀 How to Run

1. **Jalankan lingkungan Airflow menggunakan Docker Compose:**
   ```bash
   docker compose up -d

2. **Buka Airflow UI di browser melalui:**  
   [http://localhost:8080](http://localhost:8080)

3. **Aktifkan *toggle* DAG `etl_ecommerce_daily` dan klik **Trigger DAG** untuk menjalankan pipeline.**
