from typing import Dict

import dlt
from dlt.common.pipeline import LoadInfo


def assert_load_info(info: LoadInfo, expected_load_packages: int = 1) -> None:
    """Asserts that the expected number of packages was loaded and there are no failed jobs"""
    assert len(info.loads_ids) == expected_load_packages
    assert all(package.state == "loaded" for package in info.load_packages)
    info.raise_on_failed_jobs()


def table_counts(pipeline: dlt.Pipeline) -> Dict[str, int]:
    """Row counts of every data table in the pipeline dataset"""
    tables = [t["name"] for t in pipeline.default_schema.data_tables()]
    with pipeline.sql_client() as client:
        return {
            table: client.execute_sql(f"SELECT COUNT(*) FROM {client.make_qualified_table_name(table)}")[0][0]
            for table in tables
        }
