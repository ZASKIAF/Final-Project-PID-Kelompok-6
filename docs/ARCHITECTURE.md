# Arsitektur Sistem

Dokumen ini menjelaskan aliran data yang diimplementasikan pada source code repository.

## 1. Ringkasan

Sistem memiliki dua jalur ingestion:

- **Batch:** data hourly dari Open-Meteo dikumpulkan oleh Prefect flow, disimpan sebagai data mentah, divalidasi, lalu dimuat ke tabel clean dan analytics.
- **Streaming:** producer mengambil snapshot current Open-Meteo, memublikasikannya melalui MQTT, lalu consumer memvalidasi dan menyimpan event serta agregasi window.

Kedua jalur menggunakan metadata kota dan stasiun yang disimpan di PostgreSQL.

## 2. Diagram aliran data

```mermaid
flowchart TB
    subgraph Sources["Sumber Data"]
      W[Open-Meteo Weather API]
      A[Open-Meteo Air Quality API]
    end

    subgraph Batch["Jalur Batch"]
      BF[Prefect Worker / Batch Flow]
      R[(raw.weather_events)]
      V[Validation, Normalization,<br/>Deduplication, Outlier Detection]
      C[(clean tables)]
      BA[(analytics summaries)]
      AU[(audit records)]
      W --> BF
      A --> BF
      BF --> R --> V --> C
      V --> AU
      C --> BA
      BF --> AU
    end

    subgraph Stream["Jalur Streaming"]
      P[Stream Producer]
      M[Mosquitto MQTT Broker]
      SC[Stream Consumer]
      Q[MQTT DLQ Topic]
      SW[(analytics.stream_window_1m)]
      W --> P
      A --> P
      P --> M --> SC
      SC --> C
      SC --> SW
      SC --> AU
      SC --> Q
    end

    subgraph Serving["Serving dan Visualisasi"]
      API[FastAPI]
      DASH[Streamlit Dashboard]
      C --> API
      BA --> API
      SW --> API
      AU --> API
      C --> DASH
      BA --> DASH
      SW --> DASH
      AU --> DASH
      API --> DASH
    end
```

## 3. Jalur batch

Implementasi: `src/batch/weather_batch_flow.py`.

1. Prefect membuat catatan pipeline run.
2. Flow membaca `audit.watermarks` untuk setiap stasiun.
3. Flow meminta data hourly cuaca dan kualitas udara dari endpoint Open-Meteo.
4. Data mentah dicatat di `raw.weather_events`.
5. Tahap transformasi memeriksa format dan rentang nilai, timestamp, serta keberadaan metadata stasiun.
6. Data valid dimuat ke `clean.weather_readings`. Data yang ditolak dicatat di `clean.quarantine`; duplikat dicatat di `clean.duplicate_log`.
7. Deteksi outlier memberi penanda pada data yang dicurigai, tanpa otomatis membuangnya.
8. Watermark dan catatan audit diperbarui dalam alur transaksi.
9. Ringkasan batch dan before-after diperbarui di schema `analytics`.

Prefect worker menjalankan batch awal saat start, kemudian memanggil `.serve()` dengan interval dari `BATCH_INTERVAL_SEC` (default 300 detik).

## 4. Jalur streaming

Implementasi: `src/stream/producer.py`, `src/stream/consumer.py`, dan `mosquitto/mosquitto.conf`.

1. Producer mengambil snapshot current dari Open-Meteo Weather API dan Air Quality API untuk stasiun aktif.
2. Hasil fetch disimpan sementara di cache proses. Refresh API ditentukan oleh konstanta `API_REFRESH_SEC = 300`.
3. Producer menerbitkan pesan ke topic `weather/{city_id}/{station_id}/telemetry`. Interval publikasi mengikuti `STREAM_INTERVAL_SEC` (default 5 detik).
4. Nilai suhu, kelembapan, dan PM2.5 diberi variasi sintetis kecil pada saat publikasi untuk keperluan demonstrasi aliran telemetry.
5. Consumer berlangganan ke `weather/+/+/telemetry`, memeriksa payload, metadata stasiun, duplikasi, dan outlier.
6. Pesan tertentu yang gagal diproses dicatat ke karantina dan/atau diteruskan ke topic `weather/dlq`.
7. Data valid digunakan untuk memperbarui `analytics.stream_window_1m` dan kondisi alert.

**Interpretasi:** interval MQTT 5 detik menunjukkan frekuensi publikasi pesan dari producer. Interval tersebut tidak berarti Open-Meteo menyediakan observasi baru setiap lima detik.

## 5. Lapisan PostgreSQL

| Schema | Peran |
|---|---|
| `raw` | Menyimpan event mentah dari proses ingestion |
| `clean` | Menyimpan metadata, hasil validasi, karantina, dan duplikat |
| `analytics` | Menyimpan ringkasan batch, window streaming, dan perbandingan before-after |
| `audit` | Menyimpan watermark, status run, event log, row audit, alert, dan metrik |

Definisi lengkap tabel, indeks, seed data, dan grants berada di `db/init/02_schema.sql`.

## 6. Serving layer

- **FastAPI** menyediakan endpoint untuk kota, data terbaru, ringkasan batch, window streaming, data quality, monitoring, dan pengakuan alert.
- **Streamlit** menampilkan empat tab: Live Stream, Batch & Before/After, Data Quality, dan Monitoring.
- Dashboard melakukan query data ke PostgreSQL menggunakan role `api_readonly`; dashboard juga memeriksa status API dan Prefect.

## 7. Batasan arsitektur

- Sumber data adalah Open-Meteo, bukan perangkat sensor fisik.
- Streaming merupakan simulasi telemetry dari snapshot Open-Meteo yang di-cache dan dipublikasikan berkala melalui MQTT.
- Repository menyediakan deployment lokal menggunakan Docker Compose; konfigurasi deployment cloud belum disediakan.
