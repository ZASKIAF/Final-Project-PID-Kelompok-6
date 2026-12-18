# Weather & Air Quality Data Engineering Pipeline

**Final Project – Pengantar Infrastruktur Data (PID) | Kelompok 6**

Proyek ini membangun pipeline data end-to-end untuk mengumpulkan, menyimpan, memvalidasi, memproses, dan menyajikan data cuaca serta kualitas udara pada empat kota di Indonesia: **Malang, Jakarta, Medan, dan Surabaya**. Data lokasi Malang menggunakan dua stasiun, sehingga keseluruhan terdapat lima stasiun pemantauan.

Sistem menggunakan **Open-Meteo Weather API** dan **Open-Meteo Air Quality API** sebagai sumber data, PostgreSQL sebagai penyimpanan, Prefect untuk orkestrasi batch, Mosquitto MQTT untuk aliran pesan streaming, serta FastAPI dan Streamlit untuk data serving dan visualisasi. Layanan dijalankan secara lokal menggunakan Docker Compose.

> **Catatan tentang streaming:** producer mengambil snapshot kondisi terkini dari Open-Meteo dan memperbarui cache API setiap 300 detik. Snapshot yang tersimpan kemudian dipublikasikan ke MQTT mengikuti `STREAM_INTERVAL_SEC` (default 5 detik). Producer menambahkan variasi sintetis kecil pada beberapa nilai untuk mendemonstrasikan aliran telemetry. Karena itu, jalur streaming pada proyek ini merupakan **simulasi streaming berbasis snapshot Open-Meteo**, bukan pembacaan sensor fisik atau pembaruan data sumber setiap lima detik.

---

## 1. Fitur dan Komponen

| Area | Implementasi |
|---|---|
| Data source | Open-Meteo Weather API dan Air Quality API |
| Batch ingestion | Pengambilan data hourly, incremental berdasarkan watermark |
| Stream ingestion | Producer Python, MQTT Mosquitto, dan consumer Python |
| Data storage | PostgreSQL 16 dengan empat schema |
| ETL dan data quality | Normalisasi timestamp, validasi, deduplikasi, karantina, dan deteksi outlier |
| Batch orchestration | Prefect 3 dengan scheduled flow |
| Stream processing | Validasi event, DLQ, agregasi tumbling window satu menit, dan alert |
| Data serving | FastAPI REST API |
| Visualization | Streamlit dashboard |
| Deployment lokal | Dockerfile dan Docker Compose |
| Observability | Structured logging, audit tables, pipeline run records, alert, dan system metrics |

## 2. Arsitektur Sistem

```mermaid
flowchart LR
    API[Open-Meteo Weather API<br/>Open-Meteo Air Quality API]

    API -->|Hourly data| BATCH[Prefect Batch Flow]
    BATCH --> RAW[(PostgreSQL<br/>raw schema)]
    RAW --> ETL[Validation & Transformation]
    ETL --> CLEAN[(PostgreSQL<br/>clean schema)]
    CLEAN --> ANALYTICS[(analytics schema)]
    BATCH --> AUDIT[(audit schema)]

    API -->|Current snapshot| PRODUCER[Stream Producer]
    PRODUCER -->|MQTT telemetry| MQTT[Mosquitto Broker]
    MQTT --> CONSUMER[Stream Consumer]
    CONSUMER --> CLEAN
    CONSUMER --> ANALYTICS
    CONSUMER --> AUDIT
    CONSUMER -->|Invalid message| DLQ[MQTT Dead Letter Topic]

    CLEAN --> API_LAYER[FastAPI]
    ANALYTICS --> API_LAYER
    AUDIT --> API_LAYER
    CLEAN --> DASH[Streamlit Dashboard]
    ANALYTICS --> DASH
    AUDIT --> DASH
    API_LAYER --> DASH
```

Diagram menunjukkan dua jalur ingestion yang menggunakan sumber data Open-Meteo. Jalur batch mengambil data hourly dan menjalankan transformasi terjadwal. Jalur streaming menerbitkan snapshot terkini melalui MQTT untuk diproses oleh consumer. Hasilnya disimpan dalam schema PostgreSQL dan digunakan oleh API serta dashboard.

Dokumentasi lebih rinci tersedia pada [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md).

## 3. Lokasi dan Metadata Pemantauan

Database menginisialisasi empat kota dan lima stasiun berikut:

| Kota | Stasiun |
|---|---|
| Malang | Malang Pusat; Malang Utara (UB) |
| Jakarta | Jakarta Pusat |
| Medan | Medan Pusat |
| Surabaya | Surabaya Pusat |

Metadata stasiun, termasuk koordinat, didefinisikan pada `db/init/02_schema.sql`.

## 4. Database dan Data Model

PostgreSQL menggunakan empat schema untuk memisahkan data berdasarkan tahap dan fungsinya.

| Schema | Fungsi | Tabel utama |
|---|---|---|
| `raw` | Menyimpan data hasil ingestion sebelum transformasi | `weather_events` |
| `clean` | Menyimpan metadata, data valid, data karantina, dan catatan duplikat | `cities`, `stations`, `weather_readings`, `quarantine`, `duplicate_log` |
| `analytics` | Menyimpan hasil agregasi dan perbandingan kualitas data | `batch_daily_summary`, `stream_window_1m`, `before_after_summary` |
| `audit` | Menyimpan watermark, riwayat pipeline, log, audit trail, alert, dan metrik | `watermarks`, `pipeline_runs`, `event_logs`, `row_audit_trail`, `alerts`, `system_metrics` |

Definisi schema, tabel, indeks, metadata awal, dan hak akses database berada di `db/init/02_schema.sql`. Pembuatan role database berada di `db/init/01_init_roles.sh`.

## 5. Alur Pemrosesan Data

### 5.1 Batch pipeline

Batch pipeline pada `src/batch/weather_batch_flow.py` menjalankan tahapan berikut:

1. Membuat catatan eksekusi pada `audit.pipeline_runs`.
2. Membaca watermark terakhir untuk setiap stasiun.
3. Mengambil data hourly cuaca dan kualitas udara dari Open-Meteo.
4. Menyimpan data hasil ingestion ke `raw.weather_events`.
5. Melakukan validasi, normalisasi timestamp ke UTC, pencocokan metadata stasiun, dan deteksi outlier.
6. Memuat data valid, mencatat data yang ditolak atau duplikat, serta memperbarui watermark dalam proses transaksi.
7. Memperbarui ringkasan analitik dan metrik eksekusi.

Prefect worker menjalankan satu batch awal saat proses dimulai, kemudian mendaftarkan flow terjadwal menggunakan interval `BATCH_INTERVAL_SEC` (default 300 detik).

### 5.2 Streaming pipeline

Jalur streaming pada `src/stream/producer.py` dan `src/stream/consumer.py` berjalan sebagai berikut:

1. Producer mengambil snapshot terkini cuaca dan kualitas udara dari Open-Meteo.
2. Snapshot di-cache dan diperbarui setiap 300 detik.
3. Producer menerbitkan telemetry ke topic `weather/{city_id}/{station_id}/telemetry` dengan QoS 1 mengikuti interval `STREAM_INTERVAL_SEC` (default 5 detik).
4. Consumer menerima dan memvalidasi payload.
5. Pesan yang tidak valid dicatat ke tabel karantina dan/atau diteruskan ke topic DLQ `weather/dlq`, sesuai jenis kegagalannya.
6. Data valid disimpan ke PostgreSQL dan digunakan untuk membentuk agregasi tumbling window satu menit.
7. Consumer mencatat alert dan metrik pemrosesan sesuai kondisi yang terdeteksi.

### 5.3 Data quality

Implementasi validasi dan deteksi outlier berada di `src/common/validator.py`. Pemeriksaan mencakup format dan rentang nilai, timestamp, identitas stasiun, serta deteksi perubahan suhu yang tidak wajar.

Data yang ditolak disimpan pada `clean.quarantine`; catatan duplikat disimpan pada `clean.duplicate_log`. Deteksi outlier menandai data sebagai suspect dan tidak otomatis menghapusnya dari data valid.

## 6. Data Serving dan Dashboard

### FastAPI

FastAPI menyediakan endpoint berikut:

| Method | Endpoint | Kegunaan |
|---|---|---|
| `GET` | `/health` | Pemeriksaan kesehatan API |
| `GET` | `/api/v1/cities` | Daftar kota pemantauan |
| `GET` | `/api/v1/weather/latest` | Data cuaca dan kualitas udara terbaru |
| `GET` | `/api/v1/weather/daily-summary` | Ringkasan data batch harian |
| `GET` | `/api/v1/stream/windows` | Hasil agregasi streaming satu menit |
| `GET` | `/api/v1/quality/summary` | Ringkasan data quality |
| `GET` | `/api/v1/monitoring/overview` | Ringkasan monitoring |
| `POST` | `/api/v1/alerts/{alert_id}/ack` | Mengakui alert dengan akses admin |

Dokumentasi interaktif tersedia di `http://localhost:8000/docs`.

Endpoint data menggunakan API key melalui header `X-API-Key`. Endpoint pengakuan alert memerlukan peran admin.

### Streamlit Dashboard

Dashboard memiliki empat tab utama:

1. **Live Stream** – telemetry MQTT dan agregasi tumbling window satu menit.
2. **Batch & Before/After** – ringkasan batch dan dampak cleaning.
3. **Data Quality** – karantina, kode penolakan, outlier, duplikat, dan audit trail.
4. **Monitoring** – Prefect flow runs, alert, watermark, metrik performa, dan structured logs.

Dashboard mengambil data analitik secara langsung dari PostgreSQL menggunakan role `api_readonly`, serta memeriksa status API dan Prefect.

## 7. Struktur Repository

```text
Final-Project-PID-Kelompok-6/
├── .env.example
├── .gitattributes
├── .gitignore
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
├── README.md
├── .streamlit/
│   └── config.toml
├── db/
│   └── init/
│       ├── 01_init_roles.sh
│       └── 02_schema.sql
├── docs/
│   ├── ARCHITECTURE.md
│   ├── DEMO_GUIDE.md
│   └── TESTING.md
├── mosquitto/
│   └── mosquitto.conf
├── scripts/
│   ├── inject_dq_test.py
│   ├── test_failure_batch.py
│   ├── test_performance.py
│   └── test_security.py
└── src/
    ├── api/
    ├── batch/
    ├── common/
    ├── dashboard/
    └── stream/
```

## 8. Prasyarat

- Docker Desktop dalam keadaan berjalan.
- Docker Compose v2.
- Koneksi internet untuk mengakses Open-Meteo API.
- Git (opsional, untuk meng-clone repository).

## 9. Konfigurasi dan Menjalankan Sistem

### 9.1 Clone repository

```bash
git clone https://github.com/ZASKIAF/Final-Project-PID-Kelompok-6.git
cd Final-Project-PID-Kelompok-6
```

Jika repository sudah tersedia secara lokal, masuk ke direktori utama proyek.

### 9.2 Buat file environment

Windows PowerShell:

```powershell
Copy-Item .env.example .env
```

Linux/macOS:

```bash
cp .env.example .env
```

Buka `.env` dan ganti seluruh nilai `change_me_*` dengan password dan API key lokal yang kuat. **Jangan commit atau membagikan file `.env`.**

### 9.3 Validasi konfigurasi dan jalankan container

```bash
docker compose config
docker compose up -d --build
```

Periksa status layanan:

```bash
docker compose ps
```

Lihat log jika diperlukan:

```bash
docker compose logs -f --tail=100
```

### 9.4 Akses layanan

| Layanan | Alamat |
|---|---|
| Streamlit Dashboard | http://localhost:8501 |
| Prefect UI | http://localhost:4200 |
| FastAPI Swagger | http://localhost:8000/docs |
| FastAPI Health | http://localhost:8000/health |
| MQTT Broker | `localhost:1883` |

**PostgreSQL tidak dipublikasikan ke host.** Database hanya dapat diakses oleh layanan yang tergabung dalam jaringan internal Docker `pid_net`, menggunakan hostname `postgres` dan port internal `5432`. Karena itu, PostgreSQL tidak memiliki alamat `localhost` atau port host yang dapat diakses langsung dari laptop pada konfigurasi default.

Kredensial database dan API key diambil dari file `.env`. FastAPI, Prefect Worker, Stream Producer, Stream Consumer, dan Dashboard terhubung ke PostgreSQL melalui jaringan internal Docker. Konfigurasi jaringan dan layanan dapat diperiksa pada `docker-compose.yml`.

### 9.5 Menghentikan layanan

```bash
docker compose down
```

Perintah tersebut menghentikan dan menghapus container serta network, tetapi mempertahankan named volumes. Untuk menghapus data database dan volume secara permanen:

```bash
docker compose down -v
```

Gunakan opsi `-v` hanya jika memang ingin menghapus data lokal dan memulai ulang dari kondisi kosong.

## 10. Pengujian

Script pengujian tersedia pada folder `scripts/`. Jalankan dari direktori utama proyek setelah seluruh layanan aktif.

| Pengujian | Perintah |
|---|---|
| Data quality dan integrasi | `docker compose exec -T prefect-worker python -m scripts.inject_dq_test` |
| Failure handling batch | `docker compose exec -T prefect-worker python -m scripts.test_failure_batch` |
| Performance API dan MQTT | `docker compose exec -T api python -m scripts.test_performance` |
| Security | `docker compose exec -T api python -m scripts.test_security` |

Script data quality dan performance memasukkan data uji ke sistem. Jalankan pada lingkungan demonstrasi, bukan pada database produksi. Detail tujuan dan dampak tiap pengujian dijelaskan pada [`docs/TESTING.md`](docs/TESTING.md).

## 11. Keamanan dan Konfigurasi Sensitif

- File `.env` berisi password database, kredensial MQTT, dan API key. File tersebut tidak boleh dimasukkan ke Git.
- `.env.example` hanya berisi placeholder untuk membantu konfigurasi awal.
- PostgreSQL tidak memublikasikan port database ke host; akses database dibatasi melalui jaringan internal Docker `pid_net` pada port `5432`.
- PostgreSQL menggunakan role terpisah untuk proses ETL dan API.
- Role API dibatasi pada schema yang dibutuhkan dan tidak diberi akses langsung ke schema `raw`.
- MQTT broker menonaktifkan anonymous access dan menggunakan autentikasi.
- API menggunakan API key dan membedakan akses reader dan admin.

Jangan menaruh password, token, API key, atau data pribadi pada README, screenshot, log, maupun commit Git.

## 12. Batasan Implementasi

- Data berasal dari Open-Meteo Public API, bukan sensor cuaca fisik milik kelompok.
- Jalur streaming merupakan simulasi telemetry dari snapshot Open-Meteo yang di-cache, dengan publikasi MQTT berkala dan variasi sintetis kecil.
- Implementasi deployment yang disediakan repository ini menggunakan Docker Compose lokal. Deployment ke cloud bukan bagian dari konfigurasi aktif pada repository ini.
- Interval refresh sumber API dan interval publikasi MQTT adalah dua hal berbeda: refresh API 300 detik, sedangkan interval publikasi default 5 detik.

## 13. Anggota Kelompok

**Kelompok 6**

- Dendy Adrian Munthe
- Agatha Triotama
- Layla ‘Afifah Ramadhani
- Salwa Hafizhah Zhahirah
- Zaskia Fitri Nur Azizah

---

## 14. Lisensi dan Sumber Data

Data cuaca dan kualitas udara diperoleh melalui layanan publik Open-Meteo. Penggunaan API mengikuti ketentuan dan atribusi yang berlaku pada penyedia data. Repository ini dibuat untuk keperluan akademik.
