# NYC Taxi Data Ingestion Pipeline

A Dockerized pipeline that downloads New York City taxi trip data, cleans it, and loads it into PostgreSQL in batches.

![Blue pipes on a grid](pipeline-banner.png)

## What it does

* **Reads CSV and Parquet**, detecting the format from the file name
* **Loads in batches** of 100,000 rows, so large files don't have to fit in memory
* **Converts pickup and drop-off times** to real timestamps, for both yellow and green taxi files
* **Loads all or nothing:** each run is one transaction, so a failed load leaves the existing table as it was
* **Is safe to rerun:** loading the same file again replaces the table and doesn't duplicate rows

## Run it

Start PostgreSQL and pgAdmin:

```bash
docker compose up -d
```

Build the pipeline image:

```bash
docker build -t taxi_ingest:v1 .
```

Load a month of trips:

```bash
docker run --rm --network=pg-network taxi_ingest:v1 \
  --user=root \
  --password=root \
  --host=pg-db \
  --db=ny_taxi \
  --table_name=yellow_taxi_trips \
  --url=https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2023-01.parquet
```

To query the data, open pgAdmin at http://localhost:8080 and add a server with the host `pg-db`. The logins are in `docker-compose.yml` and are for local development only.

To load a file you already have, run the script directly and use `--file` instead of `--url`. The password can also come from the `POSTGRES_PASSWORD` environment variable.

## Tests

```bash
pip install -r requirements.txt pytest
pytest
```

The tests check that every row and column arrives for both formats, including files that are smaller than, equal to, and larger than one batch.

## What's in this repo

| File | What it is |
| :-- | :-- |
| [`ingest_data.py`](ingest_data.py) | The pipeline |
| [`tests/`](tests) | Tests for the pipeline |
| [`docker-compose.yml`](docker-compose.yml) | PostgreSQL and pgAdmin |
| [`Dockerfile`](Dockerfile) | Image that runs the pipeline |
| [`psql-workbench.ipynb`](psql-workbench.ipynb) | Early exploration, before the steps became a script |
| [Data dictionary](data_dictionary_trip_records_yellow.pdf) | What each yellow taxi column means |
