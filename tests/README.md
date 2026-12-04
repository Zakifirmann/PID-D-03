# Automated Testing Guide (Seams 1, 2, & 3)

Proyek ini menerapkan verifikasi otomatis 3 tingkat (*testing seams*) untuk memastikan ketahanan pipeline *end-to-end* serta pembuktian **Bonus +5 (pengujian otomatis pipeline)**.

## 1. Seam 1 & Seam 2 (`pytest` Domain, Streaming, ETL, Airflow, & Grafana)

Menjalankan seluruh unit test *in-process* (Seam 1: simulator diurnal, 4 jenis `Dirty Data Injection`, `Ground-Truth Manifest`, normalisasi Spark, evaluator aturan `Alert`, `Out-of-Range Duration`, `Dosing Recommendation`, dan `Cooldown`) serta integration test terhadap database & layanan aktif (Seam 2: MongoDB ingestion, backfill 7 hari, Pandas ETL + `Data Quality Audit` + idempotensi Star Schema 2× pada schema uji PostgreSQL sementara, Airflow 3-task DAG, dan query panel Grafana):

```bash
cd "Tugas-akhir/repo/PID-D-03"
.venv/bin/pytest -m "not integration" tests/ -v
.venv/bin/pytest tests/ -v
```

## 2. Seam 3 — Full-Stack Clean-Run Smoke Test & Audit RAM (ADR-0001)

Memverifikasi keseluruhan 9 komponen dari nol (`docker compose down -v && docker compose up --build -d`): kesiapan seluruh container tanpa OOM kill, total pemakaian RAM `docker stats --no-stream` ≤ ~5,0 GiB, aliran live 20 `Device` di MongoDB, agregat Spark 5/30 menit & `Alert` & `Out-of-Range Duration`, `Dosing Recommendation` terlacak beserta `Cooldown` & publikasi Kafka, backfill 7 hari + sukses otomatis Airflow DAG + `Data Quality Audit` (`backfill` 100,00% vs `live`) + jawaban 2 query Kriteria #3, serta respons HTTP 200 & query panel kedua dashboard Grafana.

Jalankan terhadap stack yang sedang berjalan:

```bash
cd "Tugas-akhir/repo/PID-D-03"
./scripts/smoke_test.sh
```

Jalankan *cold boot* penuh dari nol diikuti seluruh suite `pytest` (gunakan `--help` untuk opsi lengkap):

```bash
cd "Tugas-akhir/repo/PID-D-03"
./scripts/smoke_test.sh --clean-run --with-pytest
```
