# Panduan Evaluasi

## Evaluasi jaringan Master–Worker

1. Jalankan Master dan pilih jumlah Worker yang tersedia:
   `python master.py --workers 2`
2. Jalankan setiap Worker pada node yang berbeda:
   `python worker.py --host <IP-Master>`
3. Setelah Worker terhubung, gunakan perintah Master:
   - `search KATA` untuk memilih satu kata yang dicari, misalnya `search linux`.
     Masukkan sebelum job dimulai; setelah job selesai, ketik `new` dahulu.
   - `start static` untuk baseline ukuran batch tetap.
   - `start dynamic` untuk load balancing adaptif berdasarkan CPU, RAM,
     kapasitas proses, dan throughput Worker.
   - `simulate-failure WORKER-ID` saat job berjalan untuk memutus koneksi
     Worker dan menguji requeue serta pemulihan tugas.
   - `new`, lalu jalankan mode lainnya untuk membandingkan dua hasil pada
     dataset yang sama.

Setiap job menghasilkan ringkasan JSON dan CSV untuk hasil per dokumen
(termasuk kata pencarian dan jumlah kemunculannya), frekuensi kata global
lengkap, serta metrik per Worker di `results/output/`.
Grafik distribusi tugas dan utilisasi CPU/memori disimpan di `results/graphs/`.
Durasi recovery diukur sejak Master mendeteksi koneksi terputus dan memasukkan
tugas kembali ke antrean sampai hasil sukses dari tugas tersebut diterima.

## Benchmark multiprocessing lokal

Jalankan `python benchmark.py --limit 10000` untuk mengukur baseline sequential
dan variasi 1, 2, 4, 6, dan 9 proses lokal. Nilai speedup, efficiency,
throughput, CPU, dan memori tersimpan sebagai CSV/JSON beserta grafik.
`--workers 1 2 4 6 9` dapat dipakai untuk memilih variasi secara eksplisit.

Benchmark ini menggunakan beberapa proses pada **satu komputer**, bukan
pengukuran jaringan dengan node fisik. Untuk hasil distributed yang memenuhi
pengujian jumlah node, jalankan Master dan Worker pada komputer terpisah lalu
bandingkan laporan job jaringan.
