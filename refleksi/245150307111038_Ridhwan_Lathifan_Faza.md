# Refleksi Individu — Ridhwan Lathifan Faza

- **NIM / Nama:** `245150307111038` / Ridhwan Lathifan Faza
- **Kelas / Kelompok:** Kelas D, Kelompok 03 (`PID-D-03`)
- **Topik / Varian:** Topik 3 Bagian A — Greenhouse Hidroponik
- **Peran / Komponen Utama:** QA Tantangan Signature, Presentasi & Demo End-to-End

## 1. Kontribusi Teknis

Saya terlibat dalam perancangan proyek bersama dan menambahkan pengujian batas jendela 10 menit untuk rekomendasi dosis pH/EC. Saya juga menyusun slide presentasi, merapikan artefak presentasi di repositori, serta menyiapkan dan merekam demo end-to-end.

## 2. Tantangan Teknis & Cara Mengatasinya

Saya perlu memahami batas awal dan akhir jendela pada aturan rekomendasi dosis agar data tepat di dalam jendela dihitung dan data di luar jendela tidak ikut dihitung. Saya memeriksa perilaku tersebut melalui boundary test, lalu menghubungkan hasil pipeline dengan urutan demo dari simulator hingga dashboard.

## 3. Pelajaran Utama dari Proyek Akhir

Saya belajar menggunakan alur fork dan pull request untuk menyumbangkan perubahan yang terfokus, serta menyajikan alur teknis pipeline secara ringkas untuk presentasi dan demo.

## 4. Refleksi Penggunaan AI Generatif

Tim menggunakan Antigravity dengan model Gemini sebagai alat bantu pengembangan. Saya memanfaatkannya untuk membantu menyusun struktur materi presentasi dan pengujian batas jendela dosis. Saya memeriksa hasilnya dengan menjalankan `pytest`, meninjau `git diff --check`, dan menjalankan pipeline melalui Docker Compose sebelum demo.
