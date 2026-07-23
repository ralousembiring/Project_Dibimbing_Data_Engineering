"""
ETL Pipeline: E-Commerce Orders
Script ini menjalankan proses Extract, Transform, Validate, dan Load secara sekuensial.
Menghasilkan audit otomatis di terminal seperti versi Jupyter Notebook.
"""
import pandas as pd
import numpy as np
import os

# === CONFIG ===
INPUT_FILE = 'dags/raw_orders.csv'
OUTPUT_FILE = 'orders_clean.csv'
REPORT_FILE = 'summary_report.csv'

def extract():
    print("\n==================================================")
    print("Executing: EXTRACT - Baca Data Mentah")
    print("==================================================")
    
    if not os.path.exists(INPUT_FILE):
        raise FileNotFoundError(f"{INPUT_FILE} tidak ditemukan!")
        
    df = pd.read_csv(INPUT_FILE)
    
    # === INSPEKSI AWAL DATA MENTAH (Dari Notebook Step 1) ===
    print("=== ORDERS INFO ===")
    print(f"Jumlah baris awal: {len(df)}")
    print(f"Kolom: {list(df.columns)}")
    print("\n--- Info Struktur Data ---")
    df.info()
    
    print("\n=== AUDIT MASALAH DATA MENTAH ===")
    print(f"Total Duplikasi: {df.duplicated().sum()}")
    print("\nMissing values per kolom:")
    print(df.isnull().sum())
    
    # Menggunakan penanganan aman jika kolom tidak ada
    if 'total_harga' in df.columns:
        print(f"\nHarga negatif: {(df['total_harga'] < 0).sum()}")
    if 'channel' in df.columns:
        print(f"Channel unik mentah: {df['channel'].unique()}")
    if 'kota' in df.columns:
        print(f"Kota unik mentah: {df['kota'].unique()}")
        
    print("\nSUCCESS: Data mentah berhasil dimuat dan diaudit.")
    return df

def transform(df):
    print("\n==================================================")
    print("Executing: TRANSFORM - Bersihkan Data")
    print("==================================================")
    
    # 2a. Hapus duplikasi
    baris_sebelum = len(df)
    df = df.drop_duplicates()
    print(f"-> Hapus Duplikasi: Dari {baris_sebelum} menjadi {len(df)} baris.")
    
    # 2b. Hapus baris dengan harga negatif (data error)
    if 'total_harga' in df.columns:
        baris_sebelum = len(df)
        df = df[df['total_harga'] >= 0]
        print(f"-> Hapus Harga Negatif: Dari {baris_sebelum} menjadi {len(df)} baris.")
    
    # 2c. Isi missing values
    if 'customer_email' in df.columns:
        df['customer_email'] = df['customer_email'].fillna('unknown@placeholder.com')
    if 'total_harga' in df.columns:
        median_harga = df['total_harga'].median()
        df['total_harga'] = df['total_harga'].fillna(median_harga)
    print(f"-> Missing Values terisi. Sisa data null saat ini: {df.isnull().sum().sum()}")
    
    # 2d. Standarkan format tanggal
    if 'tanggal_order' in df.columns:
        df['tanggal_order'] = pd.to_datetime(df['tanggal_order'], format='mixed')
        print(f"-> Tipe Tanggal diubah: {df['tanggal_order'].dtype}")
    
    # 2e. Standarkan teks (lowercase, strip, title case)
    if 'kota' in df.columns:
        df['kota'] = df['kota'].str.strip().str.title()
    if 'channel' in df.columns:
        df['channel'] = df['channel'].str.strip().str.lower().str.replace(' ', '_')
    
    # 2f. Buat kolom baru: bulan dan kategori harga
    if 'tanggal_order' in df.columns:
        df['bulan'] = df['tanggal_order'].dt.month_name()
    if 'total_harga' in df.columns:
        df['kategori_harga'] = np.where(
            df['total_harga'] < 500000, 'kecil',
            np.where(df['total_harga'] <= 2000000, 'sedang', 'besar')
        )
        print("\nDistribusi kategori harga baru:")
        print(df['kategori_harga'].value_counts())
        
    print("\nSUCCESS: Data transformed and cleaned.")
    return df

def validate(df):
    print("\n==================================================")
    print("Executing: VALIDATE - Cek Kualitas Data")
    print("==================================================")
    
    # Dynamic check type untuk datetime agar fleksibel pada OS berbeda
    is_datetime = str(df['tanggal_order'].dtype).startswith('datetime64')
    
    checks = {
        'Tidak ada duplikat': df.duplicated().sum() == 0,
        'Tidak ada missing value': df.isnull().sum().sum() == 0,
        'Tidak ada harga negatif': (df['total_harga'] < 0).sum() == 0,
        'Tanggal tipe datetime': is_datetime,
        'Channel konsisten': len(df['channel'].unique()) <= 3 if 'channel' in df.columns else False,
    }
    
    for check, passed in checks.items():
        status = '[OK]' if passed else '[FAIL]'
        print(f"  {status} {check}")
        
    failed = [k for k, v in checks.items() if not v]
    if failed:
        raise ValueError(f"VALIDASI GAGAL: Kriteria {failed} tidak terpenuhi!")
        
    print("\nSUCCESS: All data quality gates PASSED.")
    return df

def load(df):
    print("\n==================================================")
    print("Executing: LOAD & REPORT - Simpan Hasil")
    print("==================================================")
    
    # Susun struktur kolom final sesuai urutan notebook
    kolom_final = [
        'order_id', 'product_id', 'product_name', 'kategori',
        'quantity', 'total_harga', 'tanggal_order', 'kota',
        'channel', 'status', 'customer_email',
        'bulan', 'kategori_harga'
    ]
    
    # Filter kolom yang benar-benar ada saja agar menghindari KeyError jika ada data sampel berbeda
    kolom_tersedia = [col for col in kolom_final if col in df.columns]
    orders_clean = df[kolom_tersedia]
    
    # Simpan data bersih
    orders_clean.to_csv(OUTPUT_FILE, index=False)
    print(f"Data bersih disimpan: {OUTPUT_FILE} ({len(orders_clean)} baris)")
    
    # Generate summary report per kategori
    if 'kategori' in orders_clean.columns and 'total_harga' in orders_clean.columns:
        summary = orders_clean.groupby('kategori').agg(
            total_orders=('order_id', 'count'),
            total_revenue=('total_harga', 'sum'),
            avg_revenue=('total_harga', 'mean')
        ).round(0)
        
        print("\n=== SUMMARY PER KATEGORI ===")
        print(summary)
        
        summary.to_csv(REPORT_FILE)
        print(f"\nSummary disimpan: {REPORT_FILE}")
    else:
        print("\n !!!! Kolom 'kategori'/'total_harga' tidak lengkap, gagal membuat summary report.")

if __name__ == '__main__':
    print("==================================================")
    print("          STARTING AUTOMATED ETL RUNNER           ")
    print("==================================================")
    try:
        raw_data = extract()
        clean_data = transform(raw_data)
        validated_data = validate(clean_data)
        load(validated_data)
        print("\n==================================================")
        print("       ETL PIPELINE EXECUTED SUCCESSFULLY        ")
        print("==================================================")
    except Exception as e:
        print(f"PIPELINE FAILED: {e}")