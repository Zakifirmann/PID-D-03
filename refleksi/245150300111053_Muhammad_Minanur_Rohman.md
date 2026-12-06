# Refleksi Individu — Muhammad Minanur Rohman

- **NIM / Nama:** `245150300111053` / Muhammad Minanur Rohman
- **Kelas / Kelompok:** Kelas D, Kelompok 03 (`PID-D-03`)
- **Topik / Varian:** Topik 3 Bagian A — Greenhouse Hidroponik
- **Peran / Komponen Utama:** Orchestration, Data Quality, Dashboard & CI/Integrasi

## 1. Kontribusi Teknis

Saya terlibat dalam perancangan spesifikasi bersama, meninjau dan menggabungkan PR, lalu membantu hardening pipeline. Kontribusi saya mencakup ETL Pandas dan Airflow—termasuk pemuatan star schema atomik dan watermark inkremental—perbaikan dashboard Grafana, pengujian/CI, serta pembaruan README dan laporan.

## 2. Tantangan Teknis & Cara Mengatasinya

Salah satu tantangannya adalah membuat ETL inkremental tanpa kehilangan akurasi audit data quality atau menimpa hasil sebelumnya. Saya juga membantu memastikan pemuatan star schema tidak meninggalkan data parsial ketika gagal. Perubahan diverifikasi dengan tes dan eksekusi pipeline end-to-end.

## 3. Pelajaran Utama dari Proyek Akhir

Saya belajar bahwa code review dan pengujian integrasi dapat menemukan masalah yang tidak terlihat pada implementasi awal, seperti pemuatan data parsial, pemrosesan berulang yang mahal, dan tampilan data kosong pada dashboard.

## 4. Refleksi Penggunaan AI Generatif

AI generatif digunakan sebagai alat bantu saat meninjau dan memperbaiki pipeline. Saya perlu memastikan setiap saran sesuai dengan kode dan kebutuhan sistem melalui tes, CI, serta smoke test Docker Compose. Sesuaikan keterangan alat dan proses ini dengan pengalaman pribadi sebelum pengumpulan.
