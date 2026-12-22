import sys
from pathlib import Path

import pandas as pd
import pytest
from sqlalchemy import create_engine

sys.path.insert(0, str(Path(__file__).parent.parent))
import ingest_data


@pytest.fixture
def engine(tmp_path):
    return create_engine(f'sqlite:///{tmp_path}/test.db')


def sample(rows, prefix='tpep'):
    return pd.DataFrame({
        'VendorID': 1,
        f'{prefix}_pickup_datetime': '2023-01-01 00:00:00',
        f'{prefix}_dropoff_datetime': '2023-01-01 00:10:00',
        'fare_amount': range(rows),
    })


def write(df, path):
    df.to_parquet(path) if path.suffix == '.parquet' else df.to_csv(path, index=False)
    return str(path)


@pytest.mark.parametrize('name', ['trips.parquet', 'trips.csv'])
@pytest.mark.parametrize('rows', [5, 10, 25])  # under, exactly and over one batch
def test_every_row_and_column_is_loaded(tmp_path, engine, name, rows):
    path = write(sample(rows), tmp_path / name)

    assert ingest_data.ingest(path, 'trips', engine, batch_size=10) == rows

    loaded = pd.read_sql('select * from trips', engine)
    assert list(loaded.columns) == list(sample(1).columns)
    assert sorted(loaded.fare_amount) == list(range(rows))


def test_loading_twice_does_not_duplicate_rows(tmp_path, engine):
    path = write(sample(25), tmp_path / 'trips.csv')
    for _ in range(2):
        ingest_data.ingest(path, 'trips', engine, batch_size=10)

    assert len(pd.read_sql('select * from trips', engine)) == 25


@pytest.mark.parametrize('prefix', ['tpep', 'lpep'])
def test_dates_become_timestamps(prefix):
    df = ingest_data.preprocess(sample(1, prefix))
    assert pd.api.types.is_datetime64_any_dtype(df[f'{prefix}_pickup_datetime'])


def test_download_saves_the_file(tmp_path):
    source = tmp_path / 'trips.csv'
    write(sample(3), source)
    target = tmp_path / 'downloads'
    target.mkdir()

    path = ingest_data.download(source.as_uri(), str(target))
    assert Path(path).read_text() == source.read_text()


def test_unsupported_file_type_is_rejected():
    with pytest.raises(ValueError):
        ingest_data.detect_format('trips.xlsx')
