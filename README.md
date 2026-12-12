# Proyek UAS Analisis Big Data
## Analisis Pola Keluhan dan Kinerja Penyelesaian Layanan Publik NYC 311 (Januari–Juni 2023) dengan Docker, Hadoop, dan Spark

### 1. Deskripsi Proyek
Pipeline big data end-to-end yang berjalan sepenuhnya di Docker Compose:
data NYC 311 dimasukkan ke HDFS, dihitung dengan MapReduce, dibersihkan dan
dianalisis dengan Apache Spark (DataFrame, Spark SQL, MLlib K-Means), lalu hasilnya
disimpan sebagai Parquet dan divisualisasikan di notebook Python.

Pertanyaan bisnis:
1. Jenis keluhan apa yang paling sering dilaporkan, dan kapan paling ramai (bulan dan jam)?
2. Instansi dan wilayah mana yang paling lambat menyelesaikan keluhan?
3. Lewat apa warga paling sering melapor, dan apakah berbeda tiap wilayah?

### 2. Teknologi
Docker Compose · Hadoop 3.4.2 (HDFS, YARN, MapReduce) · Apache Spark 3.5.9 (PySpark) · Parquet · Python (pandas, seaborn)

### 3. Struktur Folder
```text
proyek-uas/
├── .gitattributes
├── .gitignore
├── README.md
├── config                    # konfigurasi Hadoop (variabel lingkungan)
├── docker-compose.yml        # 6 container: namenode, datanode, resourcemanager, nodemanager, spark-master, spark-worker
├── visualisasi_nyc311.ipynb
├── grafik/                   # 4 gambar hasil visualisasi
├── jobs/
│   ├── analisis_nyc311.py    # pembersihan, 3 analisis, K-Means (PySpark)
│   ├── mapper.py             # MapReduce (Hadoop Streaming)
│   └── reducer.py
└── data/
    ├── nyc311.csv            # dataset (Tidak ada di repo, lihat bagian 6)
    └── hasil_spark/          # salinan hasil Parquet dari HDFS untuk visualisasi
```

### 4. Persyaratan
- Docker Desktop (WSL 2 di Windows) dalam keadaan berjalan.
- RAM minimal 8 GB. Batasi memori Docker/WSL sekitar 5 GB (berkas `%UserProfile%\.wslconfig`: `[wsl2]`, `memory=5GB`).
- Ruang disk kosong minimal 20 GB.
- Koneksi internet saat pertama kali (mengunduh image Docker dan dataset).
- Untuk visualisasi: Python 3 dengan `pip install pandas pyarrow matplotlib seaborn`.

### 5. Cara Menjalankan
Semua perintah dijalankan di terminal pada folder proyek.

**Langkah 1. Siapkan dataset** (lihat bagian 6) sampai berkas `data/nyc311.csv` ada.

**Langkah 2. Nyalakan klaster**
```bash
docker compose up -d
docker compose ps
```
Semua container harus berstatus running. Tunggu sekitar 1 menit, lalu cek:
- HDFS: http://localhost:9870 (Live Nodes harus 1)
- YARN: http://localhost:8088
- Spark Master: http://localhost:8080

**Langkah 3. Masukkan data ke HDFS**
```bash
docker compose exec namenode hdfs dfs -mkdir -p /user/hadoop/raw
docker compose exec namenode hdfs dfs -put /data/nyc311.csv /user/hadoop/raw/
docker compose exec namenode hdfs dfs -ls -h /user/hadoop/raw
```
Ukuran yang diharapkan: sekitar 511 MB.

**Langkah 4. Job MapReduce** (hitung laporan per jenis keluhan)
```bash
```
Hasil ada di `/user/hadoop/output/` (nama folder sesuai perintah di atas).

**Langkah 5. Job Spark** (pembersihan, analisis, K-Means)
```bash
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/jobs/analisis_nyc311.py
```
Pantau di http://localhost:8080. Hasil yang diharapkan di log:
- Total baris data bersih: **1.385.539** (dari 1.430.226 baris mentah)
- Top 1 jenis keluhan: **Illegal Parking** (220.201 laporan)

**Langkah 6. Ambil hasil dari HDFS untuk visualisasi**
```bash
docker compose exec namenode sh -c "mkdir -p /data/hasil_spark && hdfs dfs -get '/user/hadoop/output/hasil_*' /data/hasil_spark/ && hdfs dfs -get /user/hadoop/clean/nyc311_clean_parquet /data/hasil_spark/"
```

**Langkah 7. Visualisasi.** Buka `visualisasi_nyc311.ipynb` di VS Code atau Jupyter, lalu jalankan semua sel. Grafik tersimpan di `grafik/`.

**Menghentikan dan menyalakan ulang**
```bash
docker compose stop      # istirahat; data HDFS tetap ada
docker compose start     # nyalakan lagi
```
Jangan pakai `docker compose down`: data HDFS ikut terhapus dan Langkah 3 harus diulang.

### 6. Dataset
- **Nama:** 311 Service Requests from 2020 to Present (NYC Open Data)
- **Sumber:** https://data.cityofnewyork.us/Social-Services/311-Service-Requests-from-2020-to-Present/erm2-nwe9/about_data
- **Periode yang dipakai:** 1 Januari 2023 – 30 Juni 2023
- **Ukuran:** 1.430.226 baris, 15 kolom, sekitar 511 MB (CSV)
- **Lisensi:** data NYC Open Data tersedia untuk umum dan mengikuti Terms of Use NYC.gov (https://www.nyc.gov/html/data/terms.html); data disediakan untuk tujuan informasi tanpa jaminan keakuratan
- **Tanggal unduh:** [1 Desember 2026]
- **Data pribadi:** tidak ada identitas pelapor

Dataset tidak disertakan di repositori karena ukurannya. Cara membuatnya:
1. Unduh data per bulan dari API portal (filter `created_date` Januari–Juni 2023), dengan 15 kolom:
   `unique_key, created_date, closed_date, agency, agency_name, complaint_type, descriptor, location_type, incident_zip, status, resolution_description, borough, open_data_channel_type, latitude, longitude`
2. Gabungkan semua berkas dengan `scripts/gabung_311.py`, lalu simpan hasilnya sebagai `data/nyc311.csv`.

### 7. Pemecahan Masalah
| Gejala | Solusi |
|---|---|
| `Connection refused` ke namenode:8020 | NameNode baru menyala; tunggu 1 menit, cek Live Nodes di :9870 |
| Folder HDFS kosong setelah restart | Ulangi Langkah 3 |
| Live Nodes = 0 | `docker compose logs datanode` |
| Container berhenti sendiri | Naikkan memori WSL, atau `docker compose stop resourcemanager nodemanager` saat hanya memakai Spark |
| `Permission denied` saat Spark menulis ke HDFS | Pastikan `HADOOP_USER_NAME: hadoop` ada di service Spark |
| `port is already allocated` | Ubah angka kiri port, misalnya `"19870:9870"` |

### 8. Anggota Kelompok (Kelompok [5], Kelas [2023])
| Nama | NIM |
|---|---|
| [Erma Shafira Zulfianti] | [23031554012] |
| [Citra Ardhia Intan Nurhapsari] | [23031554129] |
| [Al-Zahra Mayluna] | [23031554075] |
| [Kezia Joice Cicilia Sibarani] | [23031554191] |