from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.clustering import KMeans

def main():
    spark = (
        SparkSession.builder
        .appName("Analisis_BigData_NYC311_Lengkap")
        .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    input_path = "hdfs://namenode:8020/user/hadoop/raw/nyc311.csv"
    print(f"Membaca dataset mentah dari: {input_path}")

    df_raw = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .option("multiLine", "true")
        .option("escape", '"')
        .csv(input_path))
    jumlah_awal = df_raw.count()
    print(f"Total baris awal: {jumlah_awal}")

    # a. Hapus duplikat & baris dengan kolom kunci kosong
    df_dedup = (
        df_raw
        .dropDuplicates(["unique_key"])
        .dropna(subset=["unique_key", "created_date", "complaint_type"]))

    # b. Tangani nilai kosong (null) pada kolom kategorikal & standarisasi teks
    df_filled = (
        df_dedup
        .fillna({
            "borough": "UNSPECIFIED",
            "location_type": "Unknown",
            "descriptor": "No Descriptor",
            "open_data_channel_type": "UNKNOWN",
            "status": "Unknown"})
        .withColumn("borough", F.upper(F.trim(F.col("borough"))))
        .withColumn("complaint_type", F.trim(F.col("complaint_type"))))

    # c. Konversi tipe data (timestamp & double) serta hitung durasi penyelesaian
    df_typed = (
        df_filled
        .withColumn("created_ts", F.to_timestamp("created_date"))
        .withColumn("closed_ts", F.to_timestamp("closed_date"))
        .withColumn("lat", F.col("latitude").cast("double"))
        .withColumn("lon", F.col("longitude").cast("double"))
        .withColumn(
            "resolution_hours",
            F.when(
                F.col("closed_ts").isNotNull() & (F.col("closed_ts") >= F.col("created_ts")),
                (F.unix_timestamp("closed_ts") - F.unix_timestamp("created_ts")) / 3600.0
            ).otherwise(None))
        .withColumn("created_month", F.month("created_ts"))
        .withColumn("created_hour", F.hour("created_ts")))

    # d. Filter data tidak wajar (outlier/anomali):
    # - Pastikan tahun pembuatan adalah 2023 dan waktu tutup tidak mendahului waktu buat
    # - Hapus durasi penyelesaian ekstrem (> 4320 jam / 180 hari)
    # - Jika koordinat ada, pastikan berada di batas geografis wajar New York City
    df_clean = (
        df_typed
        .filter(F.year("created_ts") == 2023)
        .filter(F.col("closed_ts").isNull() | (F.col("closed_ts") >= F.col("created_ts")))
        .filter(F.col("resolution_hours").isNull() | ((F.col("resolution_hours") >= 0) & (F.col("resolution_hours") <= 4320)))
        .filter(
            F.col("lat").isNull() | F.col("lon").isNull() |
            ((F.col("lat").between(40.45, 40.95)) & (F.col("lon").between(-74.30, -73.65)))))

    df_clean.cache()
    jumlah_bersih = df_clean.count()
    print(f"Total baris setelah pembersihan & filter anomali: {jumlah_bersih} (Dihapus: {jumlah_awal - jumlah_bersih} baris)")

    # Simpan HASIL ANTARA (dataset bersih) ke HDFS dalam format Parquet
    df_clean.write.mode("overwrite").parquet("hdfs://namenode:8020/user/hadoop/clean/nyc311_clean_parquet")
    print("Hasil antara (nyc311_clean_parquet) berhasil disimpan ke HDFS.")

    # Daftarkan Temporary View untuk menjalankan kueri Spark SQL
    df_clean.createOrReplaceTempView("nyc311_clean")


    # Pertanyaan Bisnis
    print("\n=== TOP 10 JENIS KELUHAN TERBANYAK ===")
    analisis_1 = spark.sql("""
        SELECT 
            complaint_type,
            COUNT(unique_key) AS total_keluhan,
            ROUND(COUNT(unique_key) * 100.0 / SUM(COUNT(unique_key)) OVER(), 2) AS persentase_keluhan,
            ROUND(AVG(resolution_hours), 2) AS rata_rata_jam_selesai
        FROM nyc311_clean
        GROUP BY complaint_type
        ORDER BY total_keluhan DESC
        LIMIT 10""")
    analisis_1.show(truncate=False)

    
    print("\n=== KINERJA PENYELESAIAN PER WILAYAH (BOROUGH) ===")
    analisis_2 = spark.sql("""
        SELECT 
            borough,
            COUNT(unique_key) AS total_keluhan,
            SUM(CASE WHEN status = 'Closed' THEN 1 ELSE 0 END) AS jumlah_closed,
            ROUND(SUM(CASE WHEN status = 'Closed' THEN 1 ELSE 0 END) * 100.0 / COUNT(unique_key), 2) AS tingkat_selesai_persen,
            ROUND(AVG(resolution_hours), 2) AS rata_rata_jam_selesai
        FROM nyc311_clean
        WHERE borough != 'UNSPECIFIED'
        GROUP BY borough
        ORDER BY total_keluhan DESC""")
    analisis_2.show(truncate=False)

    
    print("\n=== POLA KANAL PELAPORAN & INSTANSI UTAMA ===")
    analisis_3 = (
        df_clean
        .groupBy("open_data_channel_type", "agency", "agency_name")
        .agg(
            F.count("unique_key").alias("total_keluhan"),
            F.round(F.avg("resolution_hours"), 2).alias("rata_rata_jam_selesai"))
        .orderBy(F.desc("total_keluhan"))
        .limit(15))
    analisis_3.show(truncate=False)

    
    # Model Machine Learning Dengan Spark MLlib
    print("\n=== KLASTERISASI ZONA GEOGRAFIS KELUHAN (K-MEANS) ===")
    # Mengelompokkan titik koordinat keluhan (lat, lon) menjadi 5 klaster zona spasial
    df_geo = df_clean.select("unique_key", "borough", "complaint_type", "lat", "lon").dropna(subset=["lat", "lon"])

    assembler = VectorAssembler(inputCols=["lat", "lon"], outputCol="raw_features")
    df_vec = assembler.transform(df_geo)

    scaler = StandardScaler(inputCol="raw_features", outputCol="features", withStd=True, withMean=True)
    scaler_model = scaler.fit(df_vec)
    df_scaled = scaler_model.transform(df_vec)

    kmeans = KMeans(k=5, seed=42, featuresCol="features", predictionCol="cluster_id")
    model_kmeans = kmeans.fit(df_scaled)
    df_clustered = model_kmeans.transform(df_scaled)

    # Ringkasan karakteristik setiap klaster geografis
    hasil_klaster = (
        df_clustered
        .groupBy("cluster_id")
        .agg(
            F.count("unique_key").alias("jumlah_keluhan"),
            F.round(F.avg("lat"), 4).alias("pusat_latitude"),
            F.round(F.avg("lon"), 4).alias("pusat_longitude"),
            F.first("borough").alias("contoh_wilayah_dominan"))
        .orderBy("cluster_id"))
    hasil_klaster.show(truncate=False)

    
    # Menyimpan Hasil Akhir Ke HDFS Format Parquet 
    print("Menyimpan hasil..")
    analisis_1.write.mode("overwrite").parquet("hdfs://namenode:8020/user/hadoop/output/hasil_1_top_keluhan_parquet")
    analisis_2.write.mode("overwrite").parquet("hdfs://namenode:8020/user/hadoop/output/hasil_2_kinerja_borough_parquet")
    analisis_3.write.mode("overwrite").parquet("hdfs://namenode:8020/user/hadoop/output/hasil_3_kanal_instansi_parquet")
    hasil_klaster.write.mode("overwrite").parquet("hdfs://namenode:8020/user/hadoop/output/hasil_4_ml_kmeans_parquet")

    print("Seluruh tahapan selesai!")
    spark.stop()

if __name__ == "__main__":
    main()