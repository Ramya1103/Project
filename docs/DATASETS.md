# Datasets

Synthetic Olist-shaped data (`sentinel.datagen`) is the default so everything runs offline. To use real data:

| Dataset | Use | How |
|---|---|---|
| Olist Brazilian E-commerce (Kaggle) | orders / customers / payments | Download CSVs, rename columns or write `datasets.yaml` rules against Olist names (`order_id`, `customer_id`, `payment_value`, `order_purchase_timestamp`). Point `path:` at the files. |
| BankSim (Kaggle) | financial transactions | `positive`/`range` on `amount`, `accepted_values` on `category`, `metric_anomaly` on mean amount. |
| NYC TLC Trip Records (Parquet) | large-scale volume/schema | `source: parquet`; use `engine: spark` for months of data; monthly files make schema-drift demos natural (e.g. column additions across years). |

Always run Sentinel on **copies** with controlled defects (`scripts/make_sample_data.py --defects ...` shows the idea) so you can prove detection. Real-dataset results have not been generated in this repository; do not quote numbers for them unless you run them.
