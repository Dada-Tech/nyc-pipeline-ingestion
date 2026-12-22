#!/usr/bin/env python
"""Load NYC taxi trip data (CSV or Parquet) into PostgreSQL in batches."""

import argparse
import os
import shutil
import tempfile
import urllib.request
from time import time

import pandas as pd
import pyarrow.parquet as pq
from sqlalchemy import URL, create_engine

BATCH_SIZE = 100_000

# Yellow taxi files use the "tpep" prefix, green taxi files use "lpep"
DATETIME_COLUMNS = [
    'tpep_pickup_datetime', 'tpep_dropoff_datetime',
    'lpep_pickup_datetime', 'lpep_dropoff_datetime',
]


def detect_format(path):
    """
    Work out the file format from its extension
    :param path: file path or url
    :return: "parquet" or "csv"
    """
    name = path.split('?')[0].lower()

    if name.endswith('.parquet'):
        return 'parquet'
    if name.endswith(('.csv', '.csv.gz')):
        return 'csv'
    raise ValueError(f'Unsupported file type: {path}. Use .parquet, .csv or .csv.gz')


def download(url, directory):
    """
    Download a file
    :param url: url of the data file
    :param directory: folder to save it in
    :return: path of the downloaded file
    """
    path = os.path.join(directory, os.path.basename(url.split('?')[0]))
    print(f'downloading {url}')

    with urllib.request.urlopen(url) as response, open(path, 'wb') as file:
        shutil.copyfileobj(response, file)

    return path


def read_batches(path, batch_size=BATCH_SIZE):
    """
    Read a data file one batch at a time, so large files never have to fit in memory
    :param path: path of the data file
    :param batch_size: max rows per batch
    :return: generator of dataframes
    """
    if detect_format(path) == 'parquet':
        with pq.ParquetFile(path) as parquet_file:
            for batch in parquet_file.iter_batches(batch_size=batch_size):
                yield batch.to_pandas()
    else:
        with pd.read_csv(path, chunksize=batch_size) as reader:
            yield from reader


def preprocess(df):
    """
    Convert pickup and drop off columns to timestamps
    :param df: raw batch
    :return: cleaned batch
    """
    columns = [col for col in DATETIME_COLUMNS if col in df.columns]
    return df.assign(**{col: pd.to_datetime(df[col]) for col in columns})


def ingest(path, table_name, engine, batch_size=BATCH_SIZE):
    """
    Load a data file into a table, replacing the table if it exists.
    Everything runs in one transaction, so a failure leaves the old table untouched.
    :param path: path of the data file
    :param table_name: table to load into
    :param engine: SQLAlchemy engine
    :param batch_size: max rows per batch
    :return: number of rows loaded
    """
    total_rows = 0

    with engine.begin() as connection:
        for i, df in enumerate(read_batches(path, batch_size)):
            t_start = time()

            # the first batch creates the table, the rest are appended to it
            preprocess(df).to_sql(name=table_name, con=connection, index=False,
                                  if_exists='replace' if i == 0 else 'append')

            total_rows += len(df)
            print(f'batch {i + 1}: {len(df)} rows in {time() - t_start:.2f}s')

    print(f'finished: {total_rows} rows loaded into {table_name}')
    return total_rows


def parse_args(args=None):
    parser = argparse.ArgumentParser(
        description='Ingest CSV or Parquet data to Postgres.')

    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument('--url', help='url of the data file')
    source.add_argument('--file', help='path of a local data file')

    parser.add_argument('--user', required=True, help='username for postgres')
    parser.add_argument('--password', default=os.environ.get('POSTGRES_PASSWORD'),
                        help='password for postgres (default: $POSTGRES_PASSWORD)')
    parser.add_argument('--host', default='localhost', help='host for postgres')
    parser.add_argument('--port', type=int, default=5432, help='port for postgres')
    parser.add_argument('--db', required=True, help='database name for postgres')
    parser.add_argument('--table_name', required=True, help='table to load into')

    return parser.parse_args(args)


def main(params):
    # fail on an unsupported file type before downloading anything
    detect_format(params.url or params.file)

    engine = create_engine(URL.create(
        'postgresql', username=params.user, password=params.password,
        host=params.host, port=params.port, database=params.db))

    if params.file:
        ingest(params.file, params.table_name, engine)
        return

    with tempfile.TemporaryDirectory() as directory:
        ingest(download(params.url, directory), params.table_name, engine)


if __name__ == '__main__':
    main(parse_args())
