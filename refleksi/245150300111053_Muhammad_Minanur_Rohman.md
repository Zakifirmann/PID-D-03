# Refleksi Individu — Muhammad Minanur Rohman

- **NIM / Nama:** `245150300111053` / Muhammad Minanur Rohman
- **Kelas / Kelompok:** Kelas D, Kelompok 03 (`PID-D-03`)
- **Topik / Varian:** Topik 3 Bagian A — Greenhouse Hidroponik
- **Peran / Komponen Utama:** Orchestration, Data Quality, Dashboard & CI/Integrasi

## 1. Kontribusi Teknis

Saya terlibat dalam perancangan awal bersama di satu laptop untuk menyepakati arsitektur, kontrak data, dan pembagian tiket melalui proses `/grill-with-docs` → `/to-spec` → `/to-tickets`. Setelah kode awal diunggah ke GitHub, saya mengerjakan hardening pipeline pada PR #2 dan PR #3, mulai dari pemuatan Star Schema atomik dan ETL inkremental berbasis `etl_watermark` pada Pandas/Airflow, perbaikan kueri dan filter Grafana, penguatan guard pada Spark/Bridge/Simulator, hingga penyiapan CI GitHub Actions dan `pytest` serta melengkapi `laporan.md` dan `README.md`.

## 2. Tantangan Teknis & Cara Mengatasinya

Salah satu kendala utamanya adalah mengubah ETL `@hourly` dari pemindaian penuh `backfill` menjadi pemrosesan inkremental berbasis `etl_watermark` tanpa mengurangi akurasi audit data quality atau menimpa hasil sebelumnya, sekaligus menjaga pemuatan Star Schema tetap atomik jika terjadi kegagalan di tengah jalan. Di sisi visualisasi, saya juga memperbaiki tampilan nilai `NULL` yang sempat terbaca `OUT_OF_RANGE` serta status `Cooldown` historis di Grafana; seluruh perubahan tersebut diverifikasi melalui suite `pytest` dan eksekusi bersih `./scripts/smoke_test.sh --clean-run --with-pytest`.

## 3. Pelajaran Utama dari Proyek Akhir

Saya belajar bahwa review kode setelah implementasi awal dan pengujian integrasi dari kondisi bersih sangat penting untuk menemukan celah operasional nyata yang tidak tampak di skenario dasar, seperti pemuatan data parsial, pemindaian berulang yang memakan waktu, dan kesalahan kueri pada dashboard. Pemisahan antara pengujian offline cepat di CI dan pengujian integrasi Docker membuat iterasi perbaikan lintas jalur streaming dan batch tetap konsisten.

## 4. Refleksi Penggunaan AI Generatif

Saya menggunakan Antigravity dengan model Gemini secara terstruktur, mulai dari sesi perancangan bersama (`/grill-with-docs` → `/to-spec` → `/to-tickets`) hingga pemanfaatan `/code-review` untuk meninjau ulang codebase terhadap standar dan spesifikasi sebelum menyusun PR #2 dan PR #3. Setiap saran maupun perubahan yang dihasilkan selalu saya validasi kembali lewat tinjauan diff PR, pengujian otomatis `pytest`, alur GitHub Actions CI, serta pemeriksaan langsung seluruh layanan pada Docker Compose.
