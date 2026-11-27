```
ruff check --fix
python -m main
databricks bundle validate

databricks bundle deploy
databricks bundle run bronze_ingest

databricks bundle deploy -t prod
databricks bundle run -t prod bronze_ingest

databricks bundle destroy          # For dev
databricks bundle destroy -t prod  # For prod
```

```
-- CREATE SCHEMA IF NOT EXISTS ecom.landing;

-- CREATE EXTERNAL VOLUME ecom.landing.streaming_dataset
-- LOCATION 'r2://streaming-dataset@e2ca42020a220f9a6e637d6dc84f510c.r2.cloudflarestorage.com/';

-- check it works:
-- LIST '/Volumes/ecom/landing/streaming_dataset/';
```
