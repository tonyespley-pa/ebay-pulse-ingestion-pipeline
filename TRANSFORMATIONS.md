# Data Transformations

## 2025-11-11: Restore Title Field

- **Input:** `/mnt/data/20251110_processed/` (5,884 files)
- **Output:** `/mnt/data/20251111_transformed_with_title/` (2,942 files)
- **What:** Restored `title` from original `raw_properties` by matching post_id
- **Script:** `scripts/restore_from_original.py --input /mnt/data/20251110_processed/ --filter_path 2025-11-11/04-transformed --output /mnt/data/20251111_transformed_with_title`

---

## 2025-11-11: Store transformed_with_title to google

- **Input:** `/mnt/data/20251111_transformed_with_title/` (2,942 files)
- **Output:** GCS bucket `2025-11-11/05-transformed-with-title/`
- **What:** Uploaded transformed files with restored title field to Google Cloud Storage
- **Script:** `scripts/store_to_google.py --input /mnt/data/20251111_transformed_with_title/ --filter_path 2025-11-11/05-transformed-with-title`

---

## 2025-11-12: Upload original processed files to GCS

- **Input:** `/mnt/data/20251110_processed/` (5,884 files)
- **Output:** GCS bucket (raw and embedded posts)
- **What:** Uploaded all original processed files (posts, embedded, embedded-embedded-posts, etc.) to Google Cloud Storage
- **Script:** `python scripts/store_to_google.py --input /mnt/data/20251110_processed/`

---


