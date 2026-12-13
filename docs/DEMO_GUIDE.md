# Panduan Demonstrasi

Panduan ini membantu kelompok mendemonstrasikan alur sistem secara berurutan. Jalankan demonstrasi pada lingkungan lokal yang sudah dikonfigurasi menggunakan Docker Compose.

## A. Persiapan

1. Pastikan Docker Desktop aktif.
2. Dari direktori utama repository, jalankan:

   ```bash
   docker compose up -d --build
   docker compose ps
   ```

3. Pastikan layanan utama berjalan dan buka:
   - Streamlit: `http://localhost:8501`
   - Prefect UI: `http://localhost:4200`
   - FastAPI Swagger: `http://localhost:8000/docs`
   - FastAPI Health: `http://localhost:8000/health`

4. Siapkan terminal untuk melihat log:

   ```bash
   docker compose logs --tail=50
   ```

## B. Urutan Demonstrasi

### 1. Perkenalkan studi kasus dan sumber data

Jelaskan bahwa proyek memantau cuaca dan kualitas udara di Malang, Jakarta, Medan, dan Surabaya menggunakan lima stasiun metadata.

Tunjukkan:
- `src/batch/weather_batch_flow.py` untuk pengambilan data hourly;
- `src/stream/producer.py` untuk pengambilan snapshot current;
- `db/init/02_schema.sql` untuk metadata kota dan stasiun.

Sumber data yang digunakan adalah Open-Meteo Weather API dan Open-Meteo Air Quality API.

### 2. Tunjukkan jalur batch

Lihat log worker:

```bash
docker compose logs --tail=50 prefect-worker
```

Buka Prefect UI (`http://localhost:4200`) untuk menunjukkan flow dan riwayat eksekusi. Jelaskan bahwa worker menjalankan batch awal saat start dan kemudian menjadwalkan flow sesuai `BATCH_INTERVAL_SEC` (default 300 detik).

Uraikan tahap utama: baca watermark, extract, stage raw, transform/validate, load, update watermark, dan refresh analytics.

### 3. Tunjukkan jalur streaming

Lihat log producer dan consumer:

```bash
docker compose logs --tail=50 stream-producer stream-consumer
```

Jelaskan perbedaan dua interval:
- Producer memperbarui snapshot dari Open-Meteo setiap 300 detik.
- Producer memublikasikan telemetry MQTT setiap `STREAM_INTERVAL_SEC` (default 5 detik).

Tegaskan bahwa jalur ini merupakan simulasi streaming dari snapshot API, bukan sensor fisik dan bukan data sumber baru setiap lima detik.

### 4. Tunjukkan penyimpanan PostgreSQL

Tunjukkan empat schema: `raw`, `clean`, `analytics`, dan `audit`.

Contoh query jumlah record:

```bash
docker compose exec -T postgres psql -U postgres -d weather_pipeline_db -c "
SELECT 'raw.weather_events' AS table_name, COUNT(*) FROM raw.weather_events
UNION ALL
SELECT 'clean.weather_readings', COUNT(*) FROM clean.weather_readings
UNION ALL
SELECT 'clean.quarantine', COUNT(*) FROM clean.quarantine
UNION ALL
SELECT 'clean.duplicate_log', COUNT(*) FROM clean.duplicate_log
UNION ALL
SELECT 'analytics.stream_window_1m', COUNT(*) FROM analytics.stream_window_1m;
"
```

Jika nama database atau user di `.env` diubah, sesuaikan parameter `psql`.

### 5. Demonstrasikan data quality

Jalankan script injeksi data uji:

```bash
docker compose exec -T prefect-worker python -m scripts.inject_dq_test
```

Tunjukkan output script dan tab **Data Quality** pada dashboard. Jelaskan data yang ditolak, karantina, duplikat, serta penanda outlier.

Script ini menambahkan data uji ke database. Gunakan hanya pada lingkungan demonstrasi.

### 6. Tunjukkan hasil serving dan visualisasi

Pada Streamlit, jelaskan empat tab:
1. Live Stream.
2. Batch & Before/After.
3. Data Quality.
4. Monitoring.

Buka FastAPI Swagger (`http://localhost:8000/docs`). Gunakan API key dari `.env` melalui mekanisme Authorize, lalu tunjukkan endpoint yang relevan seperti:
- `GET /api/v1/cities`
- `GET /api/v1/weather/latest`
- `GET /api/v1/weather/daily-summary`
- `GET /api/v1/stream/windows`
- `GET /api/v1/quality/summary`
- `GET /api/v1/monitoring/overview`

Jangan menampilkan nilai API key pada screenshot atau rekaman presentasi.

### 7. Tunjukkan keamanan

Jalankan:

```bash
docker compose exec -T api python -m scripts.test_security
```

Jelaskan pemeriksaan API key, pembatasan reader/admin, autentikasi MQTT, dan pembatasan hak akses database.

### 8. Tunjukkan failure handling

Jalankan:

```bash
docker compose exec -T prefect-worker python -m scripts.test_failure_batch
```

Jelaskan bahwa pengujian sengaja menggunakan URL API yang tidak dapat diakses untuk memicu retry dan memeriksa bahwa watermark tidak maju ketika batch gagal.

### 9. Tunjukkan performance test

Jalankan:

```bash
docker compose exec -T api python -m scripts.test_performance
```

Jelaskan metrik yang benar-benar ditampilkan oleh script: latency API, hasil pengiriman burst MQTT, waktu end-to-end, throughput, serta penggunaan CPU/RAM proses penguji.

## C. Setelah demonstrasi

Lihat ringkasan log jika diperlukan:

```bash
docker compose logs --tail=100
```

Untuk menghentikan layanan tanpa menghapus data volume:

```bash
docker compose down
```

Jangan menjalankan `docker compose down -v` jika data demonstrasi masih diperlukan.
