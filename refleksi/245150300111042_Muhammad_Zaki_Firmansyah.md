# Refleksi Individu — Muhammad Zaki Firmansyah

- **NIM / Nama:** `245150300111042` / Muhammad Zaki Firmansyah
- **Kelas / Kelompok:** Kelas D, Kelompok 03 (`PID-D-03`)
- **Topik / Varian:** Topik 3 Bagian A — Greenhouse Hidroponik
- **Peran / Komponen Utama:** Ingestion, Streaming & Storage Schema

## 1. Kontribusi Teknis

Saya terlibat dalam perancangan bersama untuk menyepakati arsitektur, skema pesan, daftar perangkat, dan pembagian tiket. Saya mengerjakan implementasi awal pipeline, termasuk simulator 20 perangkat dan backfill tujuh hari, MQTT–Kafka–MongoDB, Spark Structured Streaming, skema master MySQL dan star schema PostgreSQL, serta komponen awal ETL, Airflow, Grafana, dan smoke test.

## 2. Tantangan Teknis & Cara Mengatasinya

Tantangan utama adalah mengintegrasikan banyak layanan lokal tanpa melampaui anggaran memori. Kami memilih Kafka KRaft, Airflow `LocalExecutor`, Spark `local[2]`, dan menetapkan batas memori container. Saya juga menangani konsistensi timestamp dan idempotensi backfill; hasilnya diperiksa melalui pengujian dan eksekusi pipeline bersih.

## 3. Pelajaran Utama dari Proyek Akhir

Saya belajar bahwa kontrak data dan spesifikasi yang disepakati sejak awal membantu menjaga jalur streaming dan batch tetap konsisten, terutama saat komponen dikerjakan bertahap.

## 4. Refleksi Penggunaan AI Generatif

Tim menggunakan AI generatif sebagai alat bantu pengembangan. Hasilnya tetap perlu diperiksa terhadap spesifikasi dan diuji; untuk komponen yang saya kerjakan, verifikasi dilakukan melalui pengujian otomatis serta pemeriksaan pipeline pada Docker Compose. Sesuaikan keterangan ini dengan alat dan proses yang benar-benar saya gunakan.
