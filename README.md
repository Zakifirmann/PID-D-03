# Smart Greenhouse Hydroponics — End-to-End Data Platform (`PID-D-03`)

Platform data *end-to-end* 100% lokal menggunakan Docker Compose untuk **Proyek Akhir Pengolahan dan Integrasi Data (PID) — Kelas D, Kelompok 03 (`PID-D-03`)**, **Topik 3 Bagian A / Varian A (Greenhouse Hidroponik)**. Sistem memodelkan **4 `Zone`** (`BED-01` s.d. `BED-04`) dengan **4 `Crop`** dan **20 `Device`** simulasi, menyatukan jalur **streaming real-time** (Mosquitto MQTT → Bridge → Kafka KRaft → MongoDB & Spark Structured Streaming) serta jalur **batch analitik** (backfill 7 hari → Apache Airflow `LocalExecutor` → ETL Pandas + `Data Quality Audit` → Star Schema PostgreSQL → Grafana *auto-provisioned*).

---

## Prasyarat

- **Docker Engine** dan **Docker Compose v2** (`docker compose version`).
- **RAM tersedia minimal ~6 GiB** (total pemakaian gabungan seluruh 11 container aktif terukur **`2,08–2,10 GiB`** dari target batas ADR-0001 `≤ ~5,0 GiB`, dengan `mem_limit` eksplisit pada setiap container).
- **Port host yang perlu kosong:** `3000` (Grafana), `8080` (Airflow), `5432` (PostgreSQL), `3306` (MySQL), `27017` (MongoDB), `1883` (Mosquitto MQTT), dan `9092` (Kafka).
- **Pengguna Windows:** jalankan seluruh perintah terminal melalui **WSL2** atau **Git Bash**.
- **Python 3.11+** dengan virtual environment `.venv` lokal (opsional, untuk menjalankan pengujian otomatis `pytest` dan skrip *smoke test* Seam 3 di luar container).

---

## Menjalankan Sistem dari Nol

1. Masuk ke direktori proyek dan salin templat environment (jangan pernah mengedit/mengisi kata sandi pribadi pada `.env.example` atau meng-commit `.env`):

   ```bash
   cd PID-D-03
   cp .env.example .env
   ```

2. Bersihkan state lama (bila ada) lalu bangun dan nyalakan seluruh layanan dalam satu perintah:

   ```bash
   docker compose down -v
   docker compose up --build -d
   ```

3. Pantau status container hingga seluruh layanan sehat (`healthy`/`running`) dan kontainer inisialisasi backfill (`pid-init-backfill`) selesai dengan kode keluar `0`:

   ```bash
   docker compose ps
   ```

   Saat boot bersih pertama:
   - `mysql` menginisialisasi master data `greenhouse_master` (`4 Crop`, `4 Zone`, `20 Device`).
   - `postgres` menginisialisasi dua database terpisah: `airflow` dan `greenhouse_dw` (Star Schema, tabel serving real-time `rt_*`, serta `dq_audit_summary`).
   - `init-backfill` membangkitkan **7 hari data historis** (`1 pesan/menit` per `Device` = `204.520` dokumen mentah termasuk duplikat) beserta `Ground-Truth Manifest` ke MongoDB secara idempoten.
   - `airflow` menjalankan migrasi metadata, membuka jeda DAG `greenhouse_hourly_etl`, lalu memicu `startup_initial_load` otomatis untuk mengisi Star Schema & `Data Quality Audit`.
   - `simulator`, `bridge`, `mongo-consumer`, dan `spark-streaming` mengalirkan `Telemetry Reading` live (`~20 pesan/detik`), menghitung agregat 5/30 menit, menerbitkan `Alert`, mengakumulasi `Out-of-Range Duration`, serta mengevaluasi `Dosing Recommendation` 10 menit dengan penegakan `Cooldown`.

4. Untuk menghentikan layanan setelah selesai, jalankan:

   ```bash
   docker compose down
   ```

   *(Gunakan `docker compose down -v` apabila ingin sekaligus membersihkan volume database lokal.)*

---

## Daftar Layanan, Port, & Kredensial Default

Seluruh kredensial default didefinisikan melalui templat `.env.example` untuk eksekusi lokal:

| Komponen / Layanan | Container | Port Host | Akses / Database | Kredensial Default (`.env.example`) |
| --- | --- | --- | --- | --- |
| **Grafana Dashboard** | `pid-grafana` | `3000` | `http://localhost:3000` | User: `admin` / Pass: `changeme_grafana` |
| **Apache Airflow UI** | `pid-airflow` | `8080` | `http://localhost:8080` (`LocalExecutor`) | User: `admin` / Pass: `changeme_airflow` |
| **PostgreSQL Warehouse** | `pid-postgres` | `5432` | DB `greenhouse_dw` | User: `dw_user` / Pass: `changeme_dw_pass` |
| **PostgreSQL Airflow** | `pid-postgres` | `5432` | DB `airflow` | User: `airflow` / Pass: `changeme_airflow_db` |
| **MySQL Master Data** | `pid-mysql` | `3306` | DB `greenhouse_master` | User: `pid_user` / Pass: `changeme_mysql_user` |
| **MongoDB Raw Storage** | `pid-mongodb` | `27017` | DB `greenhouse_raw` (`authSource=admin`) | User: `root` / Pass: `changeme_mongo` |
| **Mosquitto MQTT** | `pid-mosquitto` | `1883` | Topik `greenhouse/sensors/#` | Tanpa autentikasi (jaringan lokal) |
| **Kafka (KRaft)** | `pid-kafka` | `9092` | `greenhouse.telemetry.raw`, `greenhouse.alerts`, `greenhouse.recommendations` | Plaintext lokal (`localhost:9092`) |

### Dashboard Grafana (*Auto-Provisioned*)

Tanpa konfigurasi manual di UI, Grafana langsung menyediakan datasource `greenhouse-dw-postgres` dan dua dashboard:
1. **`Greenhouse Real-Time Monitor`** (*auto-refresh* 5 detik): status live 4 `Zone` + indikator warna ambang nutrisi & iklim `Crop`, grafik agregat window 5 & 30 menit, `Out-of-Range Duration`, tabel live `Alert`, serta tabel live `Dosing Recommendation` beserta status `Cooldown`.
2. **`Greenhouse Historical Analytics & Data Quality`** (rentang `now-7d`): tren 7 hari dari `fact_zone_hourly`, peringkat `Zone` paling sering di luar kondisi optimal, grafik batang total `Dosing Recommendation` per `Zone` per hari, dan tabel rekonsiliasi `Data Quality Audit` (`backfill` vs `live`).

---

## Pengaturan Parameter Simulasi & `Cooldown`

Ubah nilai pada berkas `.env` lokal sesuai kebutuhan demo atau pengujian:

| Variabel | Default | Fungsi | Cara Terapkan Perubahan |
| --- | --- | --- | --- |
| `SIM_DIRTY_RATE` | `0.05` | Rasio `Dirty Data Injection` (5% terdistribusi pada `out_of_range`, `null_value`, `inconsistent_timestamp`, `duplicate_message`) | Ubah di `.env` (mis. `0.10`), lalu `docker compose up -d simulator` (untuk live) atau `docker compose down -v && docker compose up --build -d` (untuk backfill ulang) |
| `COOLDOWN_MINUTES` | `15` | Durasi jeda `Cooldown` (menit) per `(zone_id, recommendation_type)` sebelum `Dosing Recommendation` sejenis boleh terbit ulang | Ubah di `.env` (mis. `2` untuk demo cepat), lalu `docker compose up -d spark-streaming airflow` |
| `SIM_DEVICE_COUNT` | `20` | Jumlah total `Device` referensi pada topologi standar greenhouse (4 `Zone` × 5 `Device`) | Nilai tetap sesuai katalog MySQL `01_init_master.sql` & `src/simulator/catalog.py` |
| `SIM_RATE_HZ` | `1.0` | Laju emisi live per `Device` (`1.0` pesan/detik = ~20 pesan/detik total) | Ubah di `.env`, lalu `docker compose up -d simulator` |
| `SIM_BACKFILL_DAYS` | `7` | Jumlah hari historis yang dibangkitkan oleh `init-backfill` pada resolusi 1 pesan/menit per `Device` | Ubah di `.env` sebelum eksekusi `docker compose down -v && docker compose up --build -d` |

---

## Pengujian Otomatis (Seam 1, Seam 2, & Seam 3)

Proyek menyediakan suite pengujian otomatis lengkap sebagai pembuktian ketahanan pipeline (lihat juga [tests/README.md](tests/README.md)):

1. **Menyiapkan virtual environment lokal `.venv` (cukup sekali di awal bila ingin menjalankan `pytest` atau *smoke test* dari host):**

   ```bash
   cd PID-D-03
   python3 -m venv .venv
   .venv/bin/pip install pytest pyyaml python-dotenv pandas psycopg2-binary pymysql pymongo paho-mqtt kafka-python-ng
   ```

2. **Menjalankan pengujian offline saja (tanpa perlu menyalakan Docker):**

   ```bash
   cd PID-D-03
   .venv/bin/pytest -m "not integration" tests/ -v
   ```

3. **Menjalankan seluruh suite `pytest` (offline + integrasi terhadap layanan Docker yang aktif):**

   ```bash
   cd PID-D-03
   .venv/bin/pytest tests/ -v
   ```

4. **Menjalankan *smoke test* otomatis end-to-end (Seam 3) pada stack yang sudah berjalan:**

   ```bash
   cd PID-D-03
   ./scripts/smoke_test.sh
   ```

5. **Menjalankan verifikasi *cold boot* penuh dari nol + Audit RAM ADR-0001 + seluruh `pytest`:**

   ```bash
   cd PID-D-03
   ./scripts/smoke_test.sh --clean-run --with-pytest
   ```

   Gunakan `./scripts/smoke_test.sh --help` untuk melihat seluruh opsi (`--timeout-seconds`, `--poll-interval-seconds`, `--max-ram-gib`).

---

## Struktur Direktori

```text
PID-D-03/
├── .dockerignore                # Mengecualikan berkas lokal agar build image Docker tetap ramping
├── .env.example                 # Templat variabel environment (tanpa kata sandi pribadi)
├── .gitattributes               # Menjaga line ending LF untuk skrip *.sh
├── .github/workflows/ci.yml     # CI otomatis untuk menjalankan pengujian offline pytest
├── .gitignore                   # Mengecualikan .env, .venv/, volume DB, cache, dan artefak sementara
├── docker-compose.yml           # Definisi seluruh layanan 9 komponen + mem_limit ADR-0001
├── pytest.ini                   # Konfigurasi marker pytest (offline vs integration)
├── README.md                    # Panduan menjalankan, kredensial, tuning, dan pengujian
├── laporan.md                   # Laporan teknis final (7 bagian wajib + fitur bonus + bukti)
├── slides.pdf                   # Salindia presentasi proyek akhir (PDF)
├── slides.pptx                  # PowerPoint 16:9 (teks/bentuk editable; screenshot tetap gambar)
├── slides_content.json          # Sumber teks slide; edit dari VS Code
├── requirements-slides.txt      # Dependensi pembuat presentasi
├── video-demo.link              # Tautan video demo (atau berkas video-demo.mp4, maks. 5 mnt)
├── assets/screenshots/          # Kumpulan screenshot bukti pemenuhan seluruh requirement
├── assets/reference/            # Ilustrasi yang diekstrak dari PDF referensi presentasi
├── scripts/build_slides.py      # Bangun ulang PPTX setelah mengedit slides_content.json
├── scripts/smoke_test.sh        # Pembungkus Seam 3 smoke test + --clean-run + --with-pytest
├── src/
│   ├── simulator/               # Simulator diurnal 20 Device, Dirty Data Injection, & 7d backfill
│   ├── mosquitto/               # Konfigurasi broker MQTT Mosquitto
│   ├── bridge/                  # Bridge MQTT->Kafka & consumer Kafka->MongoDB raw
│   ├── spark/                   # Spark Structured Streaming + evaluator Dosing Recommendation & Cooldown
│   ├── etl/                     # Batch ETL Pandas, Data Quality Audit, & loader Star Schema
│   ├── dags/                    # DAG Airflow greenhouse_hourly_etl (@hourly, LocalExecutor)
│   ├── airflow/                 # Dockerfile & entrypoint Airflow (migrasi + startup trigger)
│   ├── dashboard/grafana/       # Provisioning deklaratif datasource & 2 dashboard Grafana
│   ├── sql/                     # Skema inisialisasi MySQL & PostgreSQL
│   └── testing/                 # Modul Seam 3 end-to-end smoke test & RAM audit
├── tests/                       # Suite pytest Seam 1, Seam 2, & kontrak Seam 3/dokumentasi
└── refleksi/                    # Direktori refleksi individu anggota (NIM_Nama.md)
```

Untuk mengubah teks slide di VS Code, edit `slides_content.json`, lalu bangun ulang PPTX:

```bash
python -m pip install -r requirements-slides.txt
python scripts/build_slides.py
```

Presentasi terdiri dari 12 slide; slide 11 merangkum hasil proyek, sedangkan “Terima kasih” dan “Pertanyaan & diskusi” berada terpisah di slide 12. Slide pembuka dan penutup memakai ilustrasi greenhouse besar di kiri, panel hijau muda, tipografi bergaya tulisan tangan, dan aksen kuning. Slide lain memakai latar krem terang, panel hijau forest, aksen hijau daun dan kuning hangat, serta tipografi Segoe UI yang konsisten. Ilustrasi greenhouse dan petani diambil langsung dari PDF referensi dan disimpan di `assets/reference/`; teks dan bentuk tetap dapat diedit di PowerPoint.
