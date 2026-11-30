# Laporan Lab 12: Data Pipeline Automation

Repository: <https://github.com/Nabil-Aufa/lab12-pipeline-automation>

## Part B: Menjalankan pipeline manual

`make transform` membangun 8 model. `make test` menghasilkan 17 PASS dan 1 WARN.

### 1. Padanan pandas dan SQL

| pandas | `stg_sales.sql` |
|---|---|
| `to_datetime(errors="coerce")` | `try_cast(trim(order_date) as date)` |
| `to_numeric(...).fillna(0)` | `coalesce(try_cast(trim(quantity) as integer), 0)` |
| `drop_duplicates(order_id)` | `qualify row_number() over (partition by order_id order by _source_file desc) = 1` |
| Membuang quantity negatif | `where quantity >= 0` |

### 2. Tiga baris yang hilang

Jumlah baris berubah dari 244 (`raw.sales`) menjadi 242 (`stg_sales`), lalu 241 (`fact_sales`).

| Order | Penyebab | Dibuang di |
|---|---|---|
| 1011 | Muncul dua kali, satu salinan dibuang | `stg_sales` |
| 1241 | Quantity bernilai -1 | `stg_sales` |
| 1242 | Tanggal berisi `not-a-date`, sehingga menjadi NULL | `fact_sales` |

Order 1243 memiliki quantity kosong. Nilainya diubah menjadi 0, sehingga baris ini tidak dibuang.

### 3. Penyebab warning

Warning berasal dari `not_null_stg_sales_order_date` karena tanggal order 1242 tidak valid. Test ini memakai `severity: warn` sebab baris tersebut sengaja disimpan di staging, tetapi tidak dimasukkan ke `fact_sales`. Masalahnya tetap dilaporkan tanpa menghentikan pipeline.

### 4. Urutan model dbt

dbt membaca `{{ ref('stg_sales') }}` di `fact_sales.sql` sebagai dependensi. Dari semua `ref()`, dbt menyusun DAG dan membangun `stg_sales` sebelum `fact_sales`.

## Part C: Airflow

DAG dijalankan melalui scheduler Airflow dan dipicu dengan Airflow CLI. Kelima task akhirnya berhasil:

`check_source_files >> extract_load >> dbt_run >> dbt_test >> report`

- Log `report` menampilkan pendapatan per bulan dan kategori untuk Januari sampai Juni 2024.
- XCom `extract_load` berisi `{"customers": 20, "products": 10, "sales": 244}`.
- Jadwal DAG adalah `@daily`, yaitu setiap pukul 00.00 Asia/Jakarta.
- Secara default, task diulang 1 kali dengan jeda 20 detik. `dbt_test` memakai `retries=0` karena menjalankan ulang test tidak memperbaiki data.
- Pada run `partC`, percobaan pertama `extract_load` gagal karena file DuckDB sedang dikunci oleh run terjadwal yang berjalan bersamaan setelah DAG diaktifkan. Percobaan kedua berhasil melalui retry otomatis.
- Urutan awal task: `loaded >> dbt_run >> dbt_test >> report()`.

## Part D: Simulasi

| Skenario | Hasil |
|---|---|
| `make new-day` | Semua task berhasil dan Juli 2024 muncul di laporan tanpa perubahan kode |
| `make break` | `dbt_test` gagal dan `report` berstatus `upstream_failed` |
| `make fix` | Semua task kembali berhasil |

Pendapatan Juli 2024: Electronics Rp54.150.000, Furniture Rp16.400.000, dan Accessories Rp10.750.000.

Test yang gagal adalah `relationships_fact_sales_customer_id__customer_id__ref_dim_customer_`. Penyebabnya order 1289 memakai `customer_id` 999 yang tidak ada di `dim_customer`. `report` tidak berjalan, sehingga laporan dari data yang gagal diuji tidak diterbitkan.

### Diskusi: apakah data rusak sudah masuk?

Sudah. Query setelah test gagal menemukan order 1289 di `dw.fact_sales`, karena `dbt_run` selesai sebelum `dbt_test` dimulai.

`dbt build` menjalankan model dan test sesuai urutan dependensi. Jika test dengan severity error gagal, model turunannya dilewati. Namun, test pada `fact_sales` tetap berjalan setelah tabel itu dibuat. Jadi, mengganti perintah menjadi `dbt build` saja belum mencegah order 1289 masuk ke `fact_sales`.

Order tersebut dapat dicegah masuk ke `fact_sales` dengan test relasi pada `stg_sales.customer_id` terhadap `stg_customers.customer_id` yang dijalankan melalui `dbt build`. Jika test staging gagal, `fact_sales` tidak dibangun. Data mentah dan view staging tetap memuat baris tersebut. Alternatifnya, data dapat divalidasi sebelum dimuat atau dipisahkan ke tabel karantina. Solusi ini belum diterapkan di lab.

## Part E: Latihan

| No. | Hasil |
|---|---|
| 1 | `mart_sales_region_month`: penjualan per region per bulan |
| 2 | `mart_top5_products_per_category`: peringkat dengan `ROW_NUMBER()` dan `QUALIFY` |
| 3 | `mart_revenue_growth`: pertumbuhan bulanan dengan `LAG()` |
| 4 | `mart_top_customers`: peringkat semua pelanggan yang memiliki transaksi berdasarkan total belanja |
| 5 | Test `accepted_values` untuk `dim_product.category` |
| 6 | Task `export_monthly_revenue`, dijalankan setelah `report` untuk membuat `data/export/monthly_revenue.csv` |

`make transform test` membangun 12 model dan menghasilkan 18 PASS, 1 WARN, dan 0 ERROR. Warning berasal dari order 1242, sama seperti Part B. Keenam task DAG berhasil. CSV hasil ekspor berisi 53 baris data.

Pengujian Part E memakai data Januari sampai Juni 2024. Test melalui DAG juga menghasilkan 18 PASS, 1 WARN, dan 0 ERROR.

### Temuan

- Total pendapatan Rp715.600.000. Total di keempat mart baru sama dengan `fact_sales`.
- Produk dengan pendapatan tertinggi adalah Phone, Rp346.500.000.
- Pelanggan dengan belanja tertinggi adalah Budi Santoso, Rp63.750.000.
- Setiap kategori memiliki kurang dari 5 produk, sehingga mart top 5 menampilkan semua 10 produk.

| Bulan | Pendapatan (Rp) | Pertumbuhan |
|---|---:|---:|
| 2024-01 | 78.750.000 | - |
| 2024-02 | 181.150.000 | 130,03% |
| 2024-03 | 131.650.000 | -27,33% |
| 2024-04 | 83.950.000 | -36,23% |
| 2024-05 | 109.550.000 | 30,49% |
| 2024-06 | 130.550.000 | 19,17% |

## Lesson learned

Lab ini menunjukkan bahwa pipeline lebih mudah dipahami ketika setiap bagian memiliki tugas yang jelas. Python memuat data, dbt mengolah dan menguji data, sedangkan Airflow mengatur jalannya proses. Di dalam dbt, `ref()` menentukan hubungan antarmodel sehingga urutannya tidak perlu ditulis manual. Karena data mentah tetap disimpan, perubahan dari 244 menjadi 241 baris juga dapat ditelusuri sampai ke penyebabnya.

Saat pipeline dijalankan dengan Airflow, muncul kendala karena dua run mengakses file DuckDB secara bersamaan. Percobaan pertama `extract_load` gagal, tetapi retry otomatis berhasil. Kejadian ini menunjukkan bahwa retry berguna untuk gangguan sementara. Sebaliknya, data yang salah tidak akan menjadi benar hanya dengan menjalankan ulang test.

Simulasi data baru kemudian memperlihatkan manfaat otomatisasi. Data Juli langsung terbaca melalui pola nama file `sales_*.csv` tanpa perubahan kode. Namun, kemudahan ini perlu disertai pemeriksaan kualitas karena file yang bermasalah juga dapat ikut terbaca. Tingkat pemeriksaannya pun perlu dibedakan. Tanggal tidak valid yang sudah ditangani cukup menjadi warning, sedangkan pelanggan yang tidak terdaftar harus menghentikan pipeline.

Pelajaran terpenting muncul dari simulasi data rusak. Test berhasil mencegah laporan diterbitkan, tetapi order yang salah sudah masuk ke `fact_sales`. Artinya, keberadaan test saja belum cukup karena posisinya dalam pipeline juga menentukan perlindungannya. Secara keseluruhan, otomatisasi yang baik tidak hanya membuat proses berjalan sendiri, tetapi juga membantu menemukan penyebab masalah dan membatasi dampaknya.
