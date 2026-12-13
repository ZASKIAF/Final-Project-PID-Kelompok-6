# Panduan Pengujian

Dokumen ini menjelaskan script pengujian yang tersedia pada folder `scripts/`, cara menjalankannya, dan dampaknya terhadap data.

## Prasyarat

1. Docker Desktop berjalan.
2. File `.env` sudah dibuat dari `.env.example` dan nilai placeholder sudah disesuaikan.
3. Container telah dijalankan:

   ```bash
   docker compose up -d --build
   docker compose ps
   ```

Jalankan seluruh perintah dari direktori utama repository.

## 1. Data quality dan integration test

```bash
docker compose exec -T prefect-worker python -m scripts.inject_dq_test
```

Script ini mengirim payload uji ke MQTT dan menjalankan batch flow dengan record tambahan. Skenario yang disuntikkan mencakup JSON malformed, suhu kosong/tidak valid, AQI negatif, timestamp tidak sesuai, stasiun tidak dikenal, duplikat, dan nilai yang dirancang untuk menguji deteksi outlier.

Script kemudian membaca hasil karantina, outlier, duplikat, dan ringkasan before-after serta menjalankan assertion.

**Dampak:** script menambahkan record pengujian dan catatan audit ke database. Jalankan hanya pada database demonstrasi.

## 2. Failure handling test

```bash
docker compose exec -T prefect-worker python -m scripts.test_failure_batch
```

Script memanggil batch flow dengan URL API yang sengaja tidak dapat diakses. Pengujian memeriksa bahwa flow gagal setelah mekanisme retry, watermark tidak berubah, status run tercatat sebagai `FAILED_API`, dan alert `CRITICAL` bertambah.

**Dampak:** membuat catatan pipeline run gagal, log, dan alert uji pada database.

## 3. Performance test

```bash
docker compose exec -T api python -m scripts.test_performance
```

Pengujian mengukur latency endpoint FastAPI dan mengirim burst 100 pesan MQTT. Script menunggu pesan tersimpan, kemudian menampilkan waktu publish, waktu end-to-end, throughput, serta penggunaan CPU/RAM proses penguji.

**Dampak:** mengirim hingga 100 event uji ke pipeline streaming dan menambahkan data ke database.

## 4. Security test

```bash
docker compose exec -T api python -m scripts.test_security
```

Script memeriksa:

- API menolak request tanpa API key.
- API menolak API key yang salah.
- Reader dapat mengakses endpoint reader.
- Reader tidak dapat mengakses endpoint admin.
- MQTT menolak kredensial yang salah.
- Role PostgreSQL `api_readonly` tidak dapat membaca schema `raw` atau melakukan DML langsung pada tabel clean, tetapi dapat membaca data yang diizinkan.

**Catatan:** pengujian ini menggunakan kredensial dari `.env`. Jangan menyalin nilai rahasia ke dokumentasi atau screenshot.

## 5. Smoke test manual

Setelah container berjalan, lakukan pemeriksaan berikut:

| Komponen | Pemeriksaan |
|---|---|
| Docker Compose | `docker compose ps` menunjukkan layanan berjalan |
| API | Buka `http://localhost:8000/health` |
| Swagger UI | Buka `http://localhost:8000/docs` |
| Prefect | Buka `http://localhost:4200` |
| Streamlit | Buka `http://localhost:8501` |
| PostgreSQL | Periksa schema dan tabel melalui psql atau pgAdmin |
| MQTT | Periksa log producer dan consumer |

Contoh melihat log streaming:

```bash
docker compose logs --tail=50 stream-producer stream-consumer
```

## Catatan pelaporan hasil

Catat hasil aktual setiap pengujian pada saat demonstrasi, termasuk:

- waktu dan kondisi pengujian;
- perintah yang dijalankan;
- output atau status PASS/FAIL;
- metrik aktual jika ada;
- screenshot yang relevan;
- penjelasan singkat mengenai hasil.

Jangan menuliskan angka performa atau status keberhasilan sebagai hasil final sebelum script benar-benar dijalankan pada lingkungan demonstrasi.
