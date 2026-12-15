# Archive inventory for csv-to-parquet

The archive contains 4,580 files. Its installed Python distributions are `numpy==2.4.6`, `pandas==2.2.2`, `pyarrow==16.1.0`, `python-dateutil==2.9.0.post0`, `pytz==2025.2`, `tzdata==2025.2`, `six==1.17.0`.

The ZIP retains these artifacts under their original filenames.

- `python/lib/user/numpy-2.4.6-cp311-cp311-manylinux_2_27_x86_64.manylinux_2_28_x86_64.whl`
- `python/lib/user/pandas-2.2.2-cp311-cp311-manylinux_2_17_x86_64.manylinux2014_x86_64.whl`
- `python/lib/user/pyarrow-16.1.0-cp311-cp311-manylinux_2_17_x86_64.manylinux2014_x86_64.whl`

The SHA-256 of the sorted, newline-terminated UTF-8 member list is `e676320dae07cdbf2b062d5134ca8b6dbeba1b76399681b27e1a61116670e3d3`. To generate and inspect the complete list, run these commands from the migration sample directory.

```bash
python examples/prepare.py csv-to-parquet --out work/csv-to-parquet
cat work/csv-to-parquet/archive-contents.txt
```

[Application script](csv_to_parquet.py) · [Build and replay commands](../README.md#prepare-and-replay-a-sample)
