# Lab 12: Data Pipeline Automation

Proyek ini berisi pipeline data retail dengan Python, DuckDB, dbt, dan Airflow. Data CSV dimuat ke DuckDB, diolah menjadi star schema, diuji, lalu dirangkum dalam laporan dan file CSV. Proyek dikembangkan dari template [widy-cloud/lab12-pipeline-automation](https://github.com/widy-cloud/lab12-pipeline-automation).

Hasil dan pembahasan lab tersedia di [LAPORAN.md](LAPORAN.md).

## Alur pipeline

```
data/raw/*.csv
  -> check_source_files
  -> extract_load            raw.*
  -> dbt_run                 staging.* dan dw.*
  -> dbt_test
  -> report
  -> export_monthly_revenue  data/export/monthly_revenue.csv
```

| Task | Fungsi |
|---|---|
| `check_source_files` | Memeriksa ketersediaan file sumber |
| `extract_load` | Memuat CSV ke schema `raw` tanpa pembersihan data |
| `dbt_run` | Membangun staging, star schema, dan mart |
| `dbt_test` | Menguji kualitas data |
| `report` | Menampilkan pendapatan per bulan dan kategori di log |
| `export_monthly_revenue` | Mengekspor `mart_monthly_revenue` ke CSV |

DAG `retail_pipeline` memiliki jadwal `@daily` dengan zona waktu Asia/Jakarta. Secara default, task yang gagal diulang satu kali setelah 20 detik. Task `dbt_test` tidak diulang.

## Model data

| Schema | Isi |
|---|---|
| `raw` | Data sumber dengan tambahan metadata pemuatan |
| `staging` | View untuk data pelanggan, produk, dan penjualan yang sudah dibersihkan |
| `dw` | `dim_customer`, `dim_product`, `dim_date`, `fact_sales`, dan tabel mart |

| Mart | Isi |
|---|---|
| `mart_monthly_revenue` | Penjualan bulanan per kategori dan produk |
| `mart_sales_region_month` | Penjualan per region dan bulan |
| `mart_top5_products_per_category` | Maksimal lima produk per kategori berdasarkan pendapatan |
| `mart_revenue_growth` | Pertumbuhan pendapatan bulanan |
| `mart_top_customers` | Peringkat pelanggan berdasarkan total belanja |

## Kualitas data

Proyek ini memiliki 19 test dbt:

- `unique` dan `not_null` pada kolom kunci
- `not_null` pada tanggal transaksi di staging, dengan tingkat `warn`
- `relationships` antara `fact_sales` dan setiap tabel dimensi
- `accepted_values` pada kategori produk
- Pemeriksaan total negatif dan harga kosong pada `fact_sales`

Dengan data Januari sampai Juni 2024, hasilnya 18 PASS, 1 WARN, dan 0 ERROR. Warning berasal dari satu tanggal transaksi yang tidak valid.

## Struktur folder

| Folder | Isi |
|---|---|
| `.devcontainer/` | Konfigurasi environment |
| `dags/` | DAG Airflow |
| `data/raw/` | Data sumber pipeline |
| `data/incoming/` | Data Juli 2024 untuk simulasi data baru |
| `data/bad/` | Data dengan pelanggan yang tidak terdaftar untuk simulasi kegagalan test |
| `data/export/` | CSV hasil ekspor |
| `dbt/` | Model, macro, dan test dbt |
| `scripts/` | Script pemuatan data dan query |

Database DuckDB dibuat di `warehouse/` saat pipeline berjalan dan tidak disimpan di repository.

## Teknologi

Python 3.12, Apache Airflow 3.4.0, dbt Core 1.12, dbt-duckdb 1.11, DuckDB 2.0, dan GitHub Codespaces.
