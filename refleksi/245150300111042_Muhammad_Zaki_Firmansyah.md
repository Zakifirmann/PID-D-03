# Refleksi Individu — Muhammad Zaki Firmansyah

- **NIM / Nama:** `245150300111042` / Muhammad Zaki Firmansyah
- **Kelas / Kelompok:** Kelas D, Kelompok 03 (`PID-D-03`)
- **Topik / Varian:** Topik 3 Bagian A — Greenhouse Hidroponik
- **Peran / Komponen Utama:** Ingestion, Streaming & Storage Schema

## 1. Kontribusi Teknis

Saya bersama tim melakukan perancangan sistem sejak awal di satu laptop menggunakan perangkat saya melalui alur `/grill-with-docs` → `/to-spec` → `/to-tickets` untuk menyepakati arsitektur 9 komponen, kamus istilah domain, dan 5 keputusan arsitektur (`ADR-0001` s.d. `ADR-0005`). Setelah spesifikasi dan tiket tersusun, saya mengerjakan tahap `/implement` dan `/code-review` awal untuk membangun fondasi sistem sebelum mengunggahnya ke repositori GitHub milik saya (`Zakifirmann/PID-D-03`, `26` commit awal) sebagai repositori utama kelompok untuk kolaborasi PR rekan tim. Fokus utama saya berada pada komponen Ingestion, Streaming & Storage Schema, mencakup kontrak `.env.example` dan `docker-compose.yml`, skema master MySQL (`src/sql/mysql/`) dan Star Schema PostgreSQL (`src/sql/postgres/`), simulator 20 `Device` dengan pola diurnal, _dirty data injection_, `Ground-Truth Manifest`, dan backfill 7 hari (`src/simulator/`), jalur ingestion Mosquitto → Kafka KRaft → MongoDB raw (`src/mosquitto/`, `src/bridge/`), Spark Structured Streaming beserta aturan dosis pH/EC 10 menit dan `Cooldown` (`src/spark/`), serta kerangka awal ETL/Airflow, Grafana, dan `src/testing/smoke_test.py`.

## 2. Tantangan Teknis & Cara Mengatasinya

Tantangan utama yang saya tangani adalah menjaga total konsumsi RAM 11 container tetap di bawah batas `~5,0 GiB` pada lingkungan 7,5 GiB (`ADR-0001`), yang diselesaikan dengan memakai Kafka mode KRaft tanpa Zookeeper, Airflow `LocalExecutor` tanpa Celery/Redis, Spark mode `local[2]` dengan UI nonaktif, resolusi ganda _live_ 1 Hz dan _backfill_ 1 menit (`ADR-0004`), serta `mem_limit` eksplisit per container hingga pemakaian aktual stabil di kisaran `2,1–2,5 GiB`. Pada jalur ingestion dan streaming, saya juga menambahkan penjaga `next_tick_timestamp` agar jeda _sleep_ simulator tidak menabrakkan timestamp antar-tick, memastikan `init-backfill` berjalan idempoten tanpa menduplikasi dataset 7 hari di MongoDB, menerapkan `commit()` offset Kafka manual setelah `insert_many` berhasil, serta menunda pembaruan `rt_recommendation_cooldown` di PostgreSQL hingga _upsert_ ke `rt_recommendations` dan pengiriman _future_ ke Kafka `greenhouse.recommendations` terverifikasi agar _retry_ tetap aman.

## 3. Pelajaran Utama dari Proyek Akhir

Saya belajar bahwa menyepakati kontrak spesifikasi, skema pesan JSON, dan daftar istilah baku sebelum menulis kode membuat jalur _streaming_ (Spark) dan _batch_ (Pandas/Airflow) selaras sejak awal tanpa duplikasi aturan bisnis karena keduanya berbagi satu evaluator aturan dosis Python murni (`dosing_rules.py`). Selain itu, menjaga fondasi repositori yang bersih dan teruji sejak awal di GitHub mempermudah anggota tim lain melakukan _fork_ dan Pull Request untuk pengujian batas jendela (PR #1), _hardening_ ETL/Grafana (PR #2 & PR #3), hingga penyusunan presentasi dan video demo.

## 4. Refleksi Penggunaan AI Generatif

Saya memanfaatkan Google Antigravity dengan model Gemini secara terstruktur mengikuti alur `/grill-with-docs` → `/to-spec` → `/to-tickets` → `/implement` → `/code-review` (tanpa menjalankan `/retro`). AI membantu mempercepat eksplorasi keputusan desain, penyusunan kode per tiket, dan pengecekan kesesuaian terhadap spesifikasi, sementara seluruh keluarannya selalu saya verifikasi langsung lewat pengujian otomatis `pytest` (Seam 1 in-process dan Seam 2 integrasi DB), eksekusi _clean-run_ `docker compose down -v && docker compose up --build -d`, pemeriksaan `./scripts/smoke_test.sh`, serta audit RAM dengan `docker stats --no-stream`.
