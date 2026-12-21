import tempfile
import os
import unittest
from datetime import date
from pathlib import Path

import pyarrow as pa
from pyiceberg.catalog import load_catalog
from pyiceberg.transforms import MonthTransform


class IcebergTests(unittest.TestCase):
    def test_sqlite_partitions_tag_overwrite_and_time_travel(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = Path(tmp)
            location = 'file://' + root.as_posix() if os.name == 'nt' else root.as_uri()
            catalog = load_catalog('test', type='sql', uri=f'sqlite:///{root / "catalog.db"}', warehouse=location)
            catalog.create_namespace('silver')
            data = pa.table({'published_date': pa.array([date(2024, 1, 1), date(2024, 2, 1)], type=pa.date32()),
                             'salary_count': pa.array([12, 35], type=pa.int64()),
                             'median': pa.array([None, 200000.0], type=pa.float64())})
            table = catalog.create_table('silver.test', schema=data.schema)
            with table.update_spec() as spec:
                spec.add_field('published_date', MonthTransform(), 'published_month_partition')
            table.append(data)
            first = table.current_snapshot().snapshot_id
            table.manage_snapshots().create_tag(first, 'hw3').commit()
            table.overwrite(data.set_column(2, 'median', pa.array([100000.0, 200000.0])))
            table = catalog.load_table('silver.test')
            self.assertNotEqual(first, table.current_snapshot().snapshot_id)
            self.assertEqual(table.snapshot_by_name('hw3').snapshot_id, first)
            self.assertEqual(table.scan(snapshot_id=first).to_arrow()['median'].null_count, 1)
            self.assertEqual(table.scan().to_arrow()['median'].null_count, 0)
            self.assertEqual(len(table.inspect.partitions()), 2)
            self.assertGreaterEqual(len(table.inspect.snapshots()), 2)
            catalog.engine.dispose()


if __name__ == '__main__':
    unittest.main()
