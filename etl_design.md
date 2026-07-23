# ETL Pipeline Design: E-Commerce Orders

## 1. Overview
Pipeline ini memproses data transaksi e-commerce harian secara otomatis untuk mengubah data mentah yang kotor menjadi informasi yang bersih, tervalidasi, dan siap digunakan untuk kebutuhan analitik bisnis. Sistem ini dirancang menggunakan konsep pemrograman modular berbasis Python (Pandas) dan diotomatisasi secara profesional menggunakan Apache Airflow di dalam lingkungan kontainer Docker untuk menjamin konsistensi eksekusi.

## 2. Extract
- **Sumber:** Berkas log transaksi lokal bernama `raw_orders.csv`[cite: 1].
- **Format:** Comma-Separated Values (CSV) dengan struktur data tabular[cite: 1].
- **Volume:** Dataset batch yang memuat seluruh rekaman transaksi e-commerce harian.

## 3. Transform
- **Langkah 1: Deduplikasi Data (`.drop_duplicates()`)**  
  *Justifikasi:* Menghapus rekaman transaksi yang ganda guna menghindari penggelembungan (*inflation*) nilai pendapatan dan metrik total order saat dianalisis.
- **Langkah 2: Pembersihan Nilai Anomali (`total_harga >= 0`)**  
  *Justifikasi:* Mengeliminasi baris data dengan harga negatif yang dikategorikan sebagai kerusakan data (*data corruption*) karena tidak valid secara logika bisnis retail.
- **Langkah 3: Imputasi Missing Values**  
  *Justifikasi:* Mengisi kolom email kosong dengan *placeholder* `unknown@placeholder.com` untuk menjaga konsistensi tipe data, serta mengisi kolom harga yang kosong menggunakan nilai **Median** agar tidak terdistorsi oleh data pencilan (*outliers*).
- **Langkah 4: Standardisasi Teks & Format**  
  *Justifikasi:* Mengonversi string tanggal ke format `datetime` standar, membersihkan spasi teks (*whitespace stripping*), mengubah nama kota menjadi *Title Case*, dan menyeragamkan channel penjualan ke format *lowercase* berspasi garis bawah.
- **Langkah 5: Pengayaan Fitur (*Feature Engineering*)**  
  *Justifikasi:* Mengekstrak nama bulan dari tanggal transaksi dan membuat kolom baru `kategori_harga` (kecil, sedang, besar) untuk mempermudah segmentasi pasar pada analisis lanjutan.

## 4. Load
Tujuan: Sistem penyimpanan lokal yang bertindak sebagai simulasi Data Warehouse / Data Lakehouse produksi[cite: 1].
- **Format output:** 
  1. `orders_clean.csv`: Berisi basis data transaksi yang telah dibersihkan secara menyeluruh dan siap dianalisis[cite: 1].
  2. `summary_report.csv`: Berisi data agregasi total order, total pendapatan, dan rata-rata pendapatan per kategori produk untuk kebutuhan pelaporan eksekutif[cite: 1].

## 5. Orchestration
Tool: Apache Airflow (diimplementasikan di dalam kontainer Docker Desktop dengan WSL2 Backend)[cite: 1].
Schedule: `0 6 * * *` (Dieksekusi secara otomatis setiap hari tepat pukul 06:00 pagi)[cite: 1].
- **DAG flow:**  
  `start >> extract >> transform >> validate >> load >> report >> notify >> end`[cite: 1]  
  *(Data dialirkan secara aman antar-task sekuensial memanfaatkan mekanisme XComs).*

## 6. Error Handling
- **Skenario 1: Kegagalan Infrastruktur / Resource Terbatas**  
  *Penanganan:* Jika task gagal akibat masalah jaringan atau memori kontainer penuh, Airflow akan memicu **Retry Logic** otomatis hingga maksimal `3` kali percobaan dengan jeda interval `5 menit` antar-retry[cite: 1].
- **Skenario 2: Kegagalan Kualitas Data pada Tahap Validasi**  
  *Penanganan:* Task `validate` bertindak sebagai *Quality Gate* (Circuit Breaker)[cite: 1]. Jika ditemukan data kotor (duplikat atau *null*), sistem akan memicu error secara sengaja dan menghentikan seluruh pipeline secara paksa[cite: 1]. Task downstream (`load`, `report`, `notify`) otomatis dibatalkan sehingga data rusak tidak akan pernah masuk ke data warehouse[cite: 1].

## 7. Monitoring
Bagaimana cara tahu pipeline sukses?
- Keberhasilan teknis dipantau melalui diagram alur Airflow UI yang seluruh kotaknya berubah menjadi warna **Hijau (Success)**[cite: 1]. Selain itu, setiap jejak eksekusi dan durasi dicatat secara kronologis dalam berkas log lokal `pipeline_log.txt`[cite: 1]. Di akhir proses, task `notify` akan mencetak ringkasan total order dan *revenue* harian sebagai bentuk konfirmasi operasional[cite: 1].

Bagaimana cara tahu data berkualitas?
- Kualitas data dijamin melalui pemeriksaan otomatis (*sanity checks*) pada task `validate` sebelum proses pemuatan data dilakukan[cite: 1]. Uji kualitas mencakup verifikasi mutlak bahwa jumlah duplikat harus nol, tidak ada nilai *null* di semua kolom, tidak ada harga negatif, dan tipe data kolom tanggal telah bertipe *datetime*.