# Laporan Teknis Proyek Akhir PID - Topik 3 Bagian A: Greenhouse Hidroponik

**Kelompok:** `PID-D-03` (**Kelas D, Kelompok 03**)  
**Topik & Varian:** Topik 3 - *Smart Greenhouse / Precision Agriculture* (**Bagian A / Varian A: Greenhouse Hidroponik**)  
**Tanggal Pengukuran Sistem Aktual:** 24 November 2026 (`2026-11-24T15:06Z` s.d. `15:33Z`, dengan data historis 7 hari `2026-11-17T15:00Z` s.d. `2026-11-24T15:00Z`)  
**Verifikasi Ulang End-to-End:** 5 Desember 2026 melalui `./scripts/smoke_test.sh --clean-run --with-pytest` (`76 passed`)

### Daftar Anggota Kelompok (`PID-D-03`)

| Nama | NIM | Peran / Komponen Utama |
| --- | --- | --- |
| Ridhwan Lathifan Faza | `245150307111038` | QA Tantangan Signature (boundary test jendela dosis 10 menit), Presentasi & Demo End-to-End |
| Muhammad Zaki Firmansyah | `245150300111042` | Ingestion, Streaming & Storage Schema |
| Muhammad Minanur Rohman | `245150300111053` | Orchestration, Data Quality, Dashboard & CI/Integrasi |

---

## 1. Arsitektur Sistem (9 Komponen & Guardrail RAM ADR-0001)

Platform dibangun 100% lokal menggunakan Docker Compose dengan menyatukan jalur **streaming real-time** dan jalur **batch analitik** dalam anggaran memori gabungan **≤ ~5,0 GiB** (ADR-0001).

### 1.1 Diagram Arsitektur 9 Komponen

```mermaid
flowchart LR
    SIM["1. Python Simulator (20 Device, 1 Hz)"] -->|MQTT| MQTT["2. Mosquitto MQTT Broker"]
    MQTT -->|Subscribe| BRIDGE["2b. Bridge MQTT-to-Kafka"]
    BRIDGE -->|Raw JSON, key=zone_id| KAFKA["3. Apache Kafka 3.8.0 (KRaft)"]
    KAFKA -->|Consume Raw| MCONS["Bridge Consumer"]
    MCONS -->|Insert Raw + source=live| MONGO["5. MongoDB 7.0 (greenhouse_raw)"]
    SIM -->|Ground-Truth Manifest| MONGO
    INIT["One-Shot init-backfill (7 Hari, 1/min)"] -->|Backfill + Manifest| MONGO

    KAFKA -->|Micro-batch 10s| SPARK["4. Spark Structured Streaming (local[2])"]
    MYSQL["6. MySQL 8.0 (greenhouse_master)"] -->|Ambang Crop & Pump| SPARK
    SPARK -->|rt_zone_aggregates, rt_alerts, rt_oor, rt_recommendations, Cooldown| PG["8. PostgreSQL 15 (airflow + greenhouse_dw)"]
    SPARK -->|greenhouse.recommendations| KAFKA

    MYSQL -->|Dimensi Master| AIRFLOW["7. Apache Airflow 2.8.1 (LocalExecutor) + Pandas ETL"]
    MONGO -->|Raw Readings + Manifest| AIRFLOW
    AIRFLOW -->|Star Schema & dq_audit_summary| PG
    PG -->|Auto-Provisioned SQL| GRAFANA["9. Grafana 10.4.2 (2 Dashboard)"]
```

### 1.2 Keputusan Arsitektur Utama (ADR-0001 s.d. ADR-0005)

- **ADR-0001 (Batas RAM ≤ ~5,0 GiB):** Kafka berjalan dalam mode **KRaft** (tanpa Zookeeper), Airflow menggunakan **`LocalExecutor`** (tanpa Celery/Redis), Spark berjalan lokal **`local[2]`** dengan UI dinonaktifkan, tanpa kontainer tambahan non-esensial (`phpmyadmin`, `mongo-express`, `kafka-ui`, `ksqldb`), dan seluruh kontainer memasang `mem_limit` eksplisit.
- **ADR-0002 (Grafana Tunggal *Auto-Provisioned*):** Menggunakan satu instans `grafana/grafana:10.4.2` dengan provisioning deklaratif YAML/JSON (tanpa aplikasi Flask terpisah).
- **ADR-0003 (PostgreSQL Bersama):** Satu kontainer `postgres:15` melayani dua database terpisah: `airflow` (metadata) dan `greenhouse_dw` (Star Schema, tabel serving `rt_*`, dan `dq_audit_summary`), sementara `mysql:8.0` khusus untuk master data `greenhouse_master`.
- **ADR-0004 (Resolusi Ganda Live 1 Hz vs Backfill 1 Menit):** Aliran live berjalan `1 pesan/detik` per `Device` (~20 pesan/detik), sedangkan backfill 7 hari dibangkitkan pada resolusi `1 pesan/menit` per `Device` (~201.600 baris dasar = `204.520` dokumen mentah termasuk duplikat) agar kurva diurnal terjaga penuh tanpa membebani RAM Pandas.
- **ADR-0005 (`Cooldown` PostgreSQL & Evaluator Bersama):** Evaluasi aturan Tantangan Signature (rata-rata 10 menit pH/EC) ditempatkan pada modul Python murni bersama yang dipakai ulang oleh Spark `foreachBatch` (live) dan Pandas ETL (backfill 7 hari), dengan state `Cooldown` persisten pada tabel `rt_recommendation_cooldown`.

### 1.3 Audit Pemakaian RAM Aktual (`docker stats --no-stream`)

Pengukuran nyata dilakukan setelah eksekusi bersih `docker compose down -v && docker compose up --build -d` dan verifikasi pasca-review (`./scripts/smoke_test.sh --with-pytest`):

| Kontainer | Komponen | Batas (`mem_limit`) | Pemakaian Clean-Run (`3ca7cf9`) | Pemakaian Steady-State (`af5af7c`) | OOM Kill |
| --- | --- | --- | --- | --- | --- |
| `pid-mysql` | MySQL 8.0 Master Data | `512.0 MiB` | `156.40 MiB` | `155.90 MiB` | `False` |
| `pid-postgres` | PostgreSQL 15 (`airflow` + `greenhouse_dw`) | `512.0 MiB` | `78.72 MiB` | `83.93 MiB` | `False` |
| `pid-mosquitto` | Eclipse Mosquitto 2 | `64.0 MiB` | `9.34 MiB` | `9.57 MiB` | `False` |
| `pid-kafka` | Apache Kafka 3.8.0 (KRaft) | `768.0 MiB` | `418.30 MiB` | `389.80 MiB` | `False` |
| `pid-mongodb` | MongoDB 7.0 Raw Storage | `512.0 MiB` | `200.40 MiB` | `200.70 MiB` | `False` |
| `pid-simulator` | Python Simulator (20 `Device`, 1 Hz) | `128.0 MiB` | `29.45 MiB` | `29.55 MiB` | `False` |
| `pid-bridge` | Bridge MQTT → Kafka | `128.0 MiB` | `23.16 MiB` | `23.13 MiB` | `False` |
| `pid-mongo-consumer` | Consumer Kafka → MongoDB | `128.0 MiB` | `28.48 MiB` | `28.49 MiB` | `False` |
| `pid-spark-streaming` | Spark 3.5.1 Structured Streaming | `1280.0 MiB` | `590.80 MiB` | `646.30 MiB` | `False` |
| `pid-airflow` | Airflow 2.8.1 (`LocalExecutor`) + ETL | `1280.0 MiB` | `501.00 MiB` | `501.40 MiB` | `False` |
| `pid-grafana` | Grafana 10.4.2 (`GOMEMLIMIT=192MiB`) | `256.0 MiB` | `91.61 MiB` | `85.14 MiB` | `False` |
| **Total (11 Kontainer Aktif)** | **Seluruh Stack** | **`5568.0 MiB` (`5.44 GiB`)** | **`2127.66 MiB (2.08 GiB)`** | **`2153.91 MiB (2.10 GiB)`** | **0 OOM** |

> *Catatan:* Angka `5568.0 MiB` adalah jumlah pagu batas maksimal (`mem_limit`) seluruh 11 container aktif (`pid-init-backfill` memakai batas `256.0 MiB` lalu berhenti dengan kode `0` sebelum Airflow berjalan), sedangkan pemakaian RAM gabungan aktual tetap berada di **`2,08-2,10 GiB`** (≤ ~5,0 GiB sesuai ADR-0001).

![Status Kontainer dan Pemakaian RAM Docker](assets/screenshots/03-docker-status-ram.png)
*Gambar 1.1: Bukti seluruh 11 kontainer aktif berjalan sehat (`running`/`healthy`) dengan pemakaian RAM di bawah anggaran ADR-0001 (≤ ~5,0 GiB).*

---

## 2. Skema Pesan `Telemetry Reading` & Daftar 20 `Device`

### 2.1 Kontrak JSON `Telemetry Reading`

Setiap `Telemetry Reading` wajib memuat 5 field (`device_id`, `device_type`, `zone_id`, `timestamp`, `data`) tanpa menanamkan penanda bocoran `Dirty Data Injection`.

- **Contoh Aktual Tipe `nutrient`** (dari MongoDB `greenhouse_raw.sensor_readings`):
  ```json
  {
    "device_id": "BED-01-NUT-1",
    "device_type": "nutrient",
    "zone_id": "BED-01",
    "timestamp": "2026-11-24T15:33:36Z",
    "data": { "ph": 5.75, "ec_ms_cm": 1.69, "water_temp_c": 22.39 },
    "ingested_at": "2026-11-24T15:33:36.127Z",
    "source": "live"
  }
  ```
- **Contoh Skema Tipe `climate`:** `data` berisi `air_temp_c`, `humidity_pct`, dan `light_lux`:
  ```json
  {
    "device_id": "BED-01-CLM-1",
    "device_type": "climate",
    "zone_id": "BED-01",
    "timestamp": "2026-12-05T05:08:49Z",
    "data": { "air_temp_c": 23.4, "humidity_pct": 66.2, "light_lux": 18420.5 },
    "ingested_at": "2026-12-05T05:08:49.154Z",
    "source": "live"
  }
  ```
- **Contoh Skema Tipe `pump`:** `data` berisi `pump_on` (`boolean`) dan `dose_ml` (`float`):
  ```json
  {
    "device_id": "BED-01-PUMP-1",
    "device_type": "pump",
    "zone_id": "BED-01",
    "timestamp": "2026-12-05T05:08:49Z",
    "data": { "pump_on": false, "dose_ml": 0 },
    "ingested_at": "2026-12-05T05:08:49.162Z",
    "source": "live"
  }
  ```
- **Topik & Partisi:** MQTT `greenhouse/sensors/{zone_id}/{device_type}/{device_id}` → Kafka `greenhouse.telemetry.raw` (3 partisi, kunci partisi = `zone_id`).
- **Resolusi Data (ADR-0004):** Jalur `live` memancarkan **1 pesan/detik** per `Device` (~20 pesan/detik; `32.751` dokumen setelah ~27 menit aktif), sedangkan jalur `backfill` 7 hari membangkitkan **1 pesan/menit** per `Device` (`204.520` dokumen mentah di MongoDB dari 10.080 tick × 20 `Device` + `2.920` pesan duplikat).

![Topik Kafka, Dokumen MongoDB Raw, dan Manifest Data Kotor](assets/screenshots/05-kafka-mongo-ingestion.png)
*Gambar 2.1: Bukti 3 topik Kafka (`greenhouse.telemetry.raw`, `greenhouse.alerts`, `greenhouse.recommendations`), dokumen mentah MongoDB `sensor_readings` (`backfill` 7 hari dan `live`), contoh pesan JSON, serta `dirty_injection_manifest`.*

### 2.2 Master Data 4 `Zone` & 4 `Crop` (MySQL `greenhouse_master`)

| `zone_id` | `zone_name` | `crop_code` (`crop_name`) | Reservoir (L) | pH Optimal | EC Optimal (mS/cm) | Suhu Air (°C) | Suhu Udara (°C) | Kelembaban (%) |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `BED-01` | Hydroponic Bed 01 - Selada | `LETTUCE` (Selada) | `250.00` | `5.50-6.50` | `1.20-1.80` | `18.00-24.00` | `18.00-26.00` | `55.00-75.00` |
| `BED-02` | Hydroponic Bed 02 - Pakcoy | `BOK_CHOY` (Pakcoy) | `250.00` | `6.00-7.00` | `1.50-2.20` | `18.00-25.00` | `20.00-28.00` | `55.00-80.00` |
| `BED-03` | Hydroponic Bed 03 - Kangkung | `WATER_SPINACH` (Kangkung) | `300.00` | `5.50-6.50` | `1.40-2.00` | `20.00-26.00` | `22.00-30.00` | `60.00-80.00` |
| `BED-04` | Hydroponic Bed 04 - Tomat Ceri | `CHERRY_TOMATO` (Tomat Ceri) | `350.00` | `5.80-6.50` | `2.00-2.40` | `19.00-25.00` | `20.00-29.00` | `50.00-75.00` |

### 2.3 Daftar Lengkap 20 `Device`

| `zone_id` | Sensor Larutan Nutrisi (`nutrient`, 8 `Device`) | Sensor Iklim (`climate`, 8 `Device`) | Pompa Dosing/Sirkulasi (`pump`, 4 `Device`) |
| --- | --- | --- | --- |
| `BED-01` | `BED-01-NUT-1`, `BED-01-NUT-2` | `BED-01-CLM-1`, `BED-01-CLM-2` | `BED-01-PUMP-1` |
| `BED-02` | `BED-02-NUT-1`, `BED-02-NUT-2` | `BED-02-CLM-1`, `BED-02-CLM-2` | `BED-02-PUMP-1` |
| `BED-03` | `BED-03-NUT-1`, `BED-03-NUT-2` | `BED-03-CLM-1`, `BED-03-CLM-2` | `BED-03-PUMP-1` |
| `BED-04` | `BED-04-NUT-1`, `BED-04-NUT-2` | `BED-04-CLM-1`, `BED-04-CLM-2` | `BED-04-PUMP-1` |

![Master Data MySQL Greenhouse](assets/screenshots/04-mysql-master-data.png)
*Gambar 2.2: Bukti tabel master MySQL `greenhouse_master` berisi 4 `Crop`, 4 `Zone`, dan 20 `Device` (8 `climate`, 8 `nutrient`, 4 `pump`).*

---

## 3. Desain Data Warehouse (Star Schema `greenhouse_dw`)

Data Warehouse pada PostgreSQL `greenhouse_dw` memodelkan 4 tabel dimensi dan 3 tabel fakta dengan pemuatan idempoten (`ON CONFLICT DO UPDATE`) oleh DAG Airflow `greenhouse_hourly_etl`.

### 3.1 Diagram ERD Star Schema

```mermaid
erDiagram
    dim_crop ||--o{ dim_zone : "optimal_thresholds"
    dim_crop ||--o{ fact_alert : "crop_key"
    dim_crop ||--o{ fact_recommendation : "crop_key"
    dim_zone ||--o{ fact_zone_hourly : "zone_key"
    dim_zone ||--o{ fact_alert : "zone_key"
    dim_zone ||--o{ fact_recommendation : "zone_key"
    dim_device ||--o{ fact_alert : "device_key"
    dim_device ||--o{ fact_recommendation : "pump_device_key"
    dim_time ||--o{ fact_zone_hourly : "time_key"
    dim_time ||--o{ fact_alert : "time_key"
    dim_time ||--o{ fact_recommendation : "time_key"

    dim_crop {
        int crop_key PK
        varchar crop_code UK
        varchar crop_name
        numeric ph_min
        numeric ph_max
        numeric ec_min
        numeric ec_max
        numeric water_temp_min
        numeric water_temp_max
        numeric air_temp_min
        numeric air_temp_max
        numeric humidity_min
        numeric humidity_max
    }
    dim_zone {
        int zone_key PK
        varchar zone_id UK
        varchar zone_name
        int crop_key FK
        numeric reservoir_capacity_l
    }
    dim_device {
        int device_key PK
        varchar device_id UK
        varchar device_type
        varchar zone_id
        timestamptz installed_at
    }
    dim_time {
        int time_key PK
        timestamptz full_timestamp_utc UK
        date date
        smallint year
        smallint month
        smallint day
        smallint hour
        smallint day_of_week
        boolean is_daytime
    }
    fact_zone_hourly {
        int zone_key PK
        int time_key PK
        numeric avg_ph
        numeric min_ph
        numeric max_ph
        numeric avg_ec
        numeric avg_water_temp
        numeric avg_air_temp
        numeric avg_humidity
        numeric avg_light_lux
        numeric total_dose_ml
        int pump_active_minutes
        int out_of_range_minutes_ph
        int out_of_range_minutes_ec
        int reading_count
    }
    fact_alert {
        varchar alert_id PK
        int time_key FK
        int zone_key FK
        int crop_key FK
        int device_key FK
        varchar metric_name
        numeric observed_value
        numeric threshold_min
        numeric threshold_max
        varchar severity
        timestamptz triggered_at
    }
    fact_recommendation {
        varchar rec_id PK
        int time_key FK
        int zone_key FK
        int crop_key FK
        int pump_device_key FK
        varchar recommendation_type
        varchar trigger_metric
        numeric trigger_avg_value
        numeric threshold_min
        numeric threshold_max
        int sample_count
        numeric recommended_dose_ml
        timestamptz window_start
        timestamptz window_end
        timestamptz cooldown_until
        timestamptz created_at
    }
```

### 3.2 Penjelasan Dimensi dan Fakta

- **Tabel Dimensi (4 tabel):**
  - `dim_crop`: menyimpan profil ambang optimal nutrisi (`ph_min`/`max`, `ec_min`/`max`, `water_temp_min`/`max`) dan iklim (`air_temp_min`/`max`, `humidity_min`/`max`) untuk 4 `Crop` hasil sinkronisasi dari MySQL.
  - `dim_zone`: menyimpan metadata 4 `Zone` (`BED-01` s.d. `BED-04`), relasi `crop_key`, dan kapasitas reservoir larutan (`reservoir_capacity_l`).
  - `dim_device`: menyimpan daftar 20 `Device` beserta klasifikasi `device_type` (`nutrient`, `climate`, `pump`), `zone_id`, dan waktu pemasangan (`installed_at`).
  - `dim_time`: dimensi kalender berbutir per jam (`time_key` berformat `YYYYMMDDHH` UTC) yang memuat atribut `date`, `year`, `month`, `day`, `hour`, `day_of_week`, serta flag `is_daytime` (06:00-17:59 waktu lokal greenhouse / UTC simulasi) untuk analisis perbandingan diurnal siang vs malam.
- **Tabel Fakta (3 tabel):**
  - `fact_zone_hourly`: berbutir `(zone_key, time_key)` per `Zone` per jam; merangkum rata-rata dan rentang pH (`avg_ph`, `min_ph`, `max_ph`), `avg_ec`, `avg_water_temp`, `avg_air_temp`, `avg_humidity`, `avg_light_lux`, aktivitas pompa (`total_dose_ml`, `pump_active_minutes`), akumulasi `Out-of-Range Duration` (`out_of_range_minutes_ph`, `out_of_range_minutes_ec`), dan jumlah bacaan bersih (`reading_count`).
  - `fact_alert`: berbutir satu baris per event `Alert` (`alert_id`) yang terjadi pada data bersih, menyimpan `metric_name`, `observed_value`, `threshold_min`, `threshold_max`, `severity`, dan `triggered_at`.
  - `fact_recommendation`: berbutir satu baris per `Dosing Recommendation` (`rec_id`) yang lolos aturan 10 menit dan `Cooldown`, menyimpan seluruh 14 kolom keterlacakan termasuk `pump_device_key`, `trigger_metric`, `trigger_avg_value`, `sample_count`, `recommended_dose_ml`, `window_start`, `window_end`, `cooldown_until`, dan `created_at`.

### 3.3 Ringkasan Tabel & Jumlah Baris Aktual

| Kelompok Tabel | Nama Tabel | Grain / Kunci Idempoten | Jumlah Baris Aktual (`greenhouse_dw`) |
| --- | --- | --- | --- |
| Dimensi | `dim_crop` | `crop_code` | `4` |
| Dimensi | `dim_zone` | `zone_id` | `4` |
| Dimensi | `dim_device` | `device_id` | `20` |
| Dimensi | `dim_time` | `time_key` (`YYYYMMDDHH`, `2026-11-17T15:00Z` s.d. `2026-11-24T15:00Z`) | `169` |
| Fakta | `fact_zone_hourly` | `(zone_key, time_key)` | `676` |
| Fakta | `fact_alert` | `alert_id` | `17.723` |
| Fakta | `fact_recommendation` | `rec_id` | `161` |
| Audit DQ | `dq_audit_summary` | `(run_id, source, dirty_type)` | `8` (`4 backfill` + `4 live`) |
| Serving Real-Time | `rt_zone_aggregates`, `rt_alerts`, `rt_out_of_range_minutes`, `rt_recommendations`, `rt_recommendation_cooldown` | Diperbarui tiap 10 detik oleh Spark `foreachBatch` | `32`, `73`, `112`, `4`, `4` |

![Airflow DAG greenhouse_hourly_etl Success](assets/screenshots/07-airflow-dag-success.png)
*Gambar 3.1: Bukti orkestrasi Airflow `LocalExecutor` DAG `greenhouse_hourly_etl` menjalankan `sync_master_dimensions >> run_pandas_etl_and_dq_audit >> load_star_schema_facts` dengan status `success`.*

---

## 4. Ringkasan `Data Quality Audit` (Disisipkan vs. Tertangkap)

### 4.1 Mekanisme Audit Jujur & Penanganan 4 Jenis `Dirty Data Injection`

Simulator menyisipkan cacat pada laju default `SIM_DIRTY_RATE=0.05` sambil mencatat hitungan persis ke koleksi MongoDB terpisah `greenhouse_raw.dirty_injection_manifest` (**`Ground-Truth Manifest`**) tanpa flag bocoran pada dokumen `sensor_readings`. Pada jalur streaming, Spark melakukan normalisasi `timestamp` dan penyaringan *in-flight* atas nilai `null` serta nilai mustahil fisik sebelum agregasi; pada jalur batch, ETL Pandas membersihkan seluruh data mentah secara terpisah per `source` (`backfill` dan `live`) dengan kebijakan berikut:

1. **`inconsistent_timestamp` (Format & Zona Waktu Bercampur):** Simulator menyisipkan campuran Unix epoch detik, Unix epoch milidetik, dan string ISO-8601 WIB (`+07:00`). ETL Pandas mendeteksi seluruh format non-ISO-UTC, mencatatnya ke `detected_count`, lalu menormalisasi semuanya ke **UTC ISO-8601** (`normalized_ts_utc`) sehingga baris tetap terselamatkan.
2. **`out_of_range` (Nilai Mustahil Fisik):** Simulator menyuntikkan nilai mustahil fisik (contoh: pH `-1.4` atau `15.2`, EC `-2.5` atau `25.0`, suhu air `-12.0` atau `95.0 °C`, suhu udara `-15.0` atau `88.0 °C`, kelembaban `-10.0` atau `130.0 %`, cahaya `-500` atau `220.000 lux`). ETL Pandas **mengkarantina/mengeluarkan** baris tersebut dari tabel fakta analitik (`quarantine_from_analytics`) tanpa melakukan *clipping* agar nilai rata-rata tidak terdistorsi.
3. **`duplicate_message` (Pesan Ganda):** Dideduplikasi berdasarkan kunci `(device_id, normalized_ts_utc, device_type)` dengan mempertahankan entri pertama (`keep='first'`) dan mencatat kelebihan duplikat ke `detected_count`.
4. **`null_value` (Nilai Hilang):** Baris yang sebagian field sensornya `null` diimputasi menggunakan **median lokal per `(zone_id, hour)`**, sedangkan baris yang seluruh metrik sensornya `null` dikarantina agar tidak merusak agregat.

### 4.2 Hasil Rekonsiliasi Aktual `dq_audit_summary` (`audited_at = 2026-11-24T15:08:02Z`)

| `source` | `dirty_type` | `injected_count` (Manifest) | `detected_count` (ETL) | `detection_rate_pct` | Strategi Penanganan (`remediation_strategy`) |
| --- | --- | --- | --- | --- | --- |
| `backfill` | `duplicate_message` | `2.920` | `2.920` | `100,00%` | `deduplicate_by_device_ts_type_keep_first` |
| `backfill` | `inconsistent_timestamp` | `2.998` | `2.998` | `100,00%` | `normalize_to_utc_iso8601` |
| `backfill` | `null_value` | `1.987` | `1.987` | `100,00%` | `impute_zone_hour_median_or_quarantine_all_null` |
| `backfill` | `out_of_range` | `2.051` | `2.051` | `100,00%` | `quarantine_from_analytics` |
| **Total `backfill`** | **4 kategori** | **`9.956`** | **`9.956`** | **`100,00%`** | Seluruh 4 jenis tertangkap 100% akurat |
| `live` | `duplicate_message` | `29` | `29` | `100,00%` | `deduplicate_by_device_ts_type_keep_first` |
| `live` | `inconsistent_timestamp` | `24` | `25` | `104,17%` | `normalize_to_utc_iso8601` |
| `live` | `null_value` | `9` | `10` | `111,11%` | `impute_zone_hour_median_or_quarantine_all_null` |
| `live` | `out_of_range` | `15` | `16` | `106,67%` | `quarantine_from_analytics` |
| **Total `live` (snapshot awal)** | **4 kategori** | **`77`** | **`80`** | **`103,90%`** | Selisih +3 berasal dari jendela *flush* manifest simulator vs antrean Kafka→MongoDB saat ETL berjalan |

---

## 5. Hasil Tantangan Signature (`Dosing Recommendation`, Keterlacakan, & `Cooldown`)

### 5.1 Mekanisme Aturan & Penegakan `Cooldown`

Evaluator Python murni bersama (`src/spark/dosing_rules.py`) menghitung rata-rata bergerak **10 menit** per `Zone` terhadap ambang `Crop` di MySQL:
- `avg_ph > ph_max` → `ph_down` | `avg_ph < ph_min` → `ph_up`
- `avg_ec < ec_min` → `add_nutrient` | `avg_ec > ec_max` → `add_water`

Setiap event `Dosing Recommendation` yang lolos pemeriksaan `Cooldown` (default `COOLDOWN_MINUTES=15` per pasangan `(zone_id, recommendation_type)`) menyimpan **14 kolom keterlacakan** (`rec_id`, `zone_id`, `pump_device_id`, `recommendation_type`, `trigger_metric`, `trigger_avg_value`, `threshold_min`, `threshold_max`, `sample_count`, `window_start`, `window_end`, `recommended_dose_ml`, `cooldown_until`, `created_at`) ke PostgreSQL `rt_recommendations`, memperbarui `rt_recommendation_cooldown`, dan mempublikasikan salinannya ke topik Kafka `greenhouse.recommendations` hanya setelah upsert database berhasil.

### 5.2 Bukti Aktual Live Streaming (`rt_recommendations` & `rt_recommendation_cooldown`)

Pada pengujian clean-run aktif, Spark Structured Streaming menerbitkan **4 `Dosing Recommendation` terlacak** dengan 4 pesan identik di Kafka `greenhouse.recommendations` dan 4 entri aktif di `rt_recommendation_cooldown` (menekan pengulangan pada ratusan micro-batch berikutnya selama 15 menit):

| `rec_id` | `zone_id` (`pump_device_id`) | `recommendation_type` (`trigger_metric`) | `trigger_avg_value` vs Ambang | `sample_count` | Jendela 10 Menit (UTC) | `recommended_dose_ml` | `cooldown_until` (UTC) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `REC-BED-04-ph_down-20261124T150919Z` | `BED-04` (`BED-04-PUMP-1`) | `ph_down` (`ph`) | `6.501` (> `6.500`) | `324` | `14:59:19`-`15:09:19` | `5.00` | `15:24:19` |
| `REC-BED-04-add_nutrient-20261124T150939Z` | `BED-04` (`BED-04-PUMP-1`) | `add_nutrient` (`ec_ms_cm`) | `1.999` (< `2.000`) | `366` | `14:59:39`-`15:09:39` | `10.00` | `15:24:39` |
| `REC-BED-02-ph_down-20261124T151039Z` | `BED-02` (`BED-02-PUMP-1`) | `ph_down` (`ph`) | `7.001` (> `7.000`) | `482` | `15:00:39`-`15:10:39` | `5.00` | `15:25:39` |
| `REC-BED-02-add_nutrient-20261124T151109Z` | `BED-02` (`BED-02-PUMP-1`) | `add_nutrient` (`ec_ms_cm`) | `1.499` (< `1.500`) | `542` | `15:01:09`-`15:11:09` | `10.00` | `15:26:09` |

Sementara pada data historis 7 hari, evaluator bersama yang dipanggil ETL Pandas menghasilkan **`161` `Dosing Recommendation`** di `fact_recommendation` (total **`1.590,00 mL`**) dengan penegakan `Cooldown` 15 menit secara kronologis.

![Dashboard Grafana Real-Time Monitor Bagian Atas](assets/screenshots/06a-grafana-realtime-top.png)
*Gambar 5.1: Dashboard Grafana `Greenhouse Real-Time Monitor` (bagian atas): status kepatuhan ambang 4 `Zone`, grafik window 5 & 30 menit, serta `Out-of-Range Duration`.*

![Dashboard Grafana Real-Time Monitor Bagian Bawah](assets/screenshots/06b-grafana-realtime-bottom.png)
*Gambar 5.2: Dashboard Grafana `Greenhouse Real-Time Monitor` (bagian bawah): tabel live `Alert` dan tabel live `Dosing Recommendation` lengkap dengan kolom keterlacakan dan status `Cooldown`.*

---

## 6. Tiga Temuan Berbasis Data Nyata (Historis 7 Hari + Streaming)

### Temuan 1: `BED-04` (Tomat Ceri) Paling Sering di Luar Kondisi Optimal, Didominasi Penyimpangan EC *(Jawaban Query Kriteria #3A)*

Query analitik Star Schema `SQL_ZONE_MOST_OUT_OF_RANGE` (`fact_zone_hourly` + `fact_alert` + `dim_zone` + `dim_crop`) menghasilkan peringkat berikut:

| Peringkat | `zone_id` | `crop_name` | `Out-of-Range Duration` pH (mnt) | `Out-of-Range Duration` EC (mnt) | Total `Out-of-Range Duration` (mnt) | Total `Alert` | Total Pompa Aktif (mnt) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| **1** | **`BED-04`** | **Tomat Ceri (Cherry Tomato)** | `716` | `2.304` | **`3.020`** | **`5.695`** (`4.377` EC, `1.318` pH) | `2.327` (`34.905,0 mL`) |
| 2 | `BED-02` | Pakcoy (Bok Choy) | `1.011` | `1.313` | `2.324` | `4.475` (`2.512` EC, `1.963` pH) | `1.345` (`13.450,0 mL`) |
| 3 | `BED-03` | Kangkung (Water Spinach) | `363` | `1.749` | `2.112` | `3.996` (`3.417` EC, `579` pH) | `1.832` (`21.984,0 mL`) |
| 4 | `BED-01` | Selada (Lettuce) | `221` | `1.640` | `1.861` | `3.557` (`3.136` EC, `421` pH) | `1.344` (`10.752,0 mL`) |

**Analisis:** **`BED-04` (`Tomat Ceri`) menempati posisi #1** dengan **`3.020` menit** `Out-of-Range Duration` (62,3% lebih tinggi dibanding `BED-01`) dan **`5.695` `Alert`**. Faktor utamanya adalah pita toleransi EC Tomat Ceri yang sempit (`2.00-2.40 mS/cm`, lebar `0.40 mS/cm` dibanding `0.60-0.70 mS/cm` pada `Crop` lain) serta intensitas *drift* tinggi (`1.5`), sehingga `76,3%` deviasi di `BED-04` dan `75,8%` total `Alert` greenhouse (`13.442` dari `17.723`) dipicu oleh `ec_ms_cm`.

### Temuan 2: `BED-01` Mendominasi Total `Dosing Recommendation` Harian (`157` dari `161` Event) Akibat Drift Lambat di Tepi Ambang *(Jawaban Query Kriteria #3B)*

Query `SQL_RECOMMENDATIONS_PER_ZONE_PER_DAY` (`fact_recommendation` + `dim_zone` + `dim_time`) menunjukkan sebaran **`161` `Dosing Recommendation`** (`1.590,00 mL`) selama rentang 7 hari (`2026-11-17` s.d. `2026-11-24`):

| Tanggal (UTC) | `BED-01` (Selada) | `BED-02` (Pakcoy) | `BED-04` (Tomat Ceri) | Total Harian | Total Dosis (mL) |
| --- | --- | --- | --- | --- | --- |
| `2026-11-17` | `8` (`80,00 mL`) | `2` (`15,00 mL`) | `2` (`15,00 mL`) | `12` | `110,00` |
| `2026-11-18` | `21` (`210,00 mL`) | `0` | `0` | `21` | `210,00` |
| `2026-11-19` | `22` (`220,00 mL`) | `0` | `0` | `22` | `220,00` |
| `2026-11-20` | `22` (`220,00 mL`) | `0` | `0` | `22` | `220,00` |
| `2026-11-21` | `24` (`240,00 mL`) | `0` | `0` | `24` | `240,00` |
| `2026-11-22` | `23` (`230,00 mL`) | `0` | `0` | `23` | `230,00` |
| `2026-11-23` | `23` (`230,00 mL`) | `0` | `0` | `23` | `230,00` |
| `2026-11-24` | `14` (`140,00 mL`) | `0` | `0` | `14` | `140,00` |
| **Total 7 Hari** | **`157` (`1.570,00 mL`)** | **`2` (`15,00 mL`)** | **`2` (`15,00 mL`)** | **`161`** | **`1.590,00`** |

**Analisis:** Kontras dengan Temuan 1, `BED-01` menghasilkan **`157` rekomendasi (`97,5%` dari total)** (terdiri atas `156 × add_water` dengan rata-rata pemicu `ec_ms_cm = 1.804` dan `1 × add_nutrient` dengan rata-rata `1.199`), sedangkan `BED-02` dan `BED-04` masing-masing hanya `2` rekomendasi di awal jendela dan `BED-03` `0`. Hal ini terjadi karena dengan intensitas *drift* paling kecil (`0.8`), EC pada `BED-01` melampaui ambang `1.80 mS/cm` secara perlahan tanpa langsung menembus histeresis pompa (`1.86 mS/cm`), sehingga rata-rata 10 menit konsisten memicu `add_water` tiap kali `Cooldown` 15 menit berakhir (`21-24` kali/hari). Sebaliknya, pada `BED-03`/`BED-04`, deviasi tajam segera memicu pompa pemulihan sebelum rata-rata jendela per jam melampaui ambang penahan.

### Temuan 3: Kurva Diurnal Siang-Malam Terkonfirmasi Tajam dan Pipeline Beroperasi Stabil di Bawah 43% Anggaran RAM

Agregasi `fact_zone_hourly` bergabung dengan `dim_time` membuktikan perbedaan diurnal yang realistis antara siang (`is_daytime = true`) dan malam (`is_daytime = false`):

| Periode | Rata-rata Cahaya (`light_lux`) | Suhu Udara (`air_temp_c`) | Suhu Air (`water_temp_c`) | Kelembaban (`humidity_pct`) | Rata-rata pH | Rata-rata EC (mS/cm) |
| --- | --- | --- | --- | --- | --- | --- |
| **Siang Hari (`is_daytime = true`)** | **`22.298,5 lux`** | **`25,90 °C`** | **`22,76 °C`** | **`61,53 %`** | `6,155` | `1,815` |
| **Malam Hari (`is_daytime = false`)** | **`1,0 lux`** | **`22,36 °C`** | **`20,99 °C`** | **`70,93 %`** | `6,153` | `1,816` |

Cahaya turun hingga mendekati nol pada malam hari (`1,0 lux`), suhu udara dan air turun masing-masing `3,54 °C` dan `1,77 °C`, serta kelembaban naik berlawanan arah sebesar `9,40` poin persen, sementara pH dan EC tetap terkendali oleh siklus dosing. Seluruh validasi otomatis (Seam 1, Seam 2, dan Seam 3 *clean-run*) lulus 100% dengan konsumsi RAM gabungan **`2,08-2,10 GiB`** (≤ `42%` dari batas `5,00 GiB` ADR-0001) dan nol insiden OOM kill.

![Dashboard Grafana Historical Analytics dan Data Quality](assets/screenshots/08-grafana-historical.png)
*Gambar 6.1: Dashboard Grafana `Greenhouse Historical Analytics & Data Quality`: tren diurnal 7 hari, peringkat `Zone` paling sering keluar kondisi optimal (`BED-04`), total `Dosing Recommendation` harian per `Zone` (`BED-01`), dan rekonsiliasi `Data Quality Audit` (`backfill` & `live`).*

---

## 7. Pengujian Otomatis Pipeline & Fitur Bonus

Sesuai kriteria bonus pada rubrik penilaian (**pengujian otomatis pipeline**), proyek dilengkapi rangkaian pengujian otomatis terstruktur dan integrasi berkelanjutan tanpa menambah beban memori kontainer:

- **Suite Pengujian Otomatis `pytest` (`76` pengujian):** Mencakup pengujian logika offline (simulator, bridge MQTT-Kafka, aturan Spark & `Dosing Recommendation`, Pandas ETL, serta kontrak dokumentasi & higiene repositori) serta pengujian integrasi langsung terhadap layanan Docker (MySQL, MongoDB, PostgreSQL, Airflow, dan Grafana).
- **Verifikasi End-to-End & Audit RAM (`scripts/smoke_test.sh`):** Menyediakan eksekusi otomatis `--clean-run --with-pytest` dari kondisi nol (`docker compose down -v && docker compose up --build -d`) untuk memeriksa status sehat seluruh kontainer, ketersediaan data backfill 7 hari + aliran live, eksekusi Spark + `Cooldown`, keberhasilan DAG Airflow, aksesibilitas HTTP 200 Grafana, serta audit batas RAM ADR-0001.
- **GitHub Actions CI (`.github/workflows/ci.yml`):** Menjalankan `pytest -m "not integration" tests/ -v` secara otomatis pada setiap `push` dan `pull_request` ke branch `main`.

![Hasil Pengujian Otomatis Smoke Test dan Pytest](assets/screenshots/09-smoke-test-passed.png)
*Gambar 7.1: Bukti eksekusi `./scripts/smoke_test.sh --with-pytest`: seluruh pemeriksaan pipeline end-to-end dan `76` pengujian `pytest` lulus (`PASSED`).*

---

## 8. Pernyataan Transparan Penggunaan AI Generatif

Sesuai kebijakan AI Generatif pada panduan proyek akhir, kelompok menyatakan secara transparan bahwa asisten AI generatif (**Antigravity** dengan model **Gemini**) digunakan sebagai alat bantu pengembangan melalui alur rekayasa terstruktur (**grilling** keputusan arsitektur, penyusunan **spec** dan **vertical-slice tickets**, siklus **TDD**, serta **two-axis code-review**):
- **Bagian yang dibantu AI:** perancangan struktur ADR & spesifikasi, penyusunan kode simulator, bridge MQTT-Kafka, Spark Structured Streaming & evaluator `Dosing Recommendation`, pipeline Pandas ETL + loader Star Schema, DAG Airflow, provisioning JSON/YAML Grafana, penulisan suite pengujian otomatis (`pytest` & *smoke test* Seam 3), serta penyusunan draf `README.md` dan `laporan.md`.
- **Penyuntingan setelah pengembangan:** pengisian tabel peran dan penyusunan draf awal refleksi individu dibantu Copilot SDK berdasarkan panduan kelompok; setiap anggota wajib meninjau dan mengoreksi refleksinya sendiri sebelum pengumpulan.
- **Verifikasi & Tanggung Jawab Kelompok:** Seluruh kode dijalankan dan diverifikasi secara nyata di lingkungan Docker lokal dari eksekusi bersih (`docker compose down -v && docker compose up --build -d`), seluruh angka pada laporan ini diambil langsung dari query aktual MySQL, MongoDB, PostgreSQL `greenhouse_dw`, dan `docker stats --no-stream`, serta setiap anggota kelompok memahami dan siap menjelaskan mekanisme komponen masing-masing pada sesi demo dan tanya jawab.
