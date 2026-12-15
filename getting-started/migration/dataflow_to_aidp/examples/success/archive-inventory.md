# Archive inventory for success

The archive contains 16,040 files. Its installed Python distributions are `oci==2.160.2`, `certifi==2025.8.3`, `cffi==2.0.0`, `circuitbreaker==2.1.3`, `cryptography==44.0.3`, `pycparser==2.23`, `pyOpenSSL==24.3.0`, `python-dateutil==2.9.0.post0`, `pytz==2025.2`, `six==1.17.0`.

The ZIP retains these artifacts under their original filenames.

- `python/lib/user/cffi-2.0.0-cp311-cp311-manylinux2014_x86_64.manylinux_2_17_x86_64.whl`
- `python/lib/user/cryptography-44.0.3-cp39-abi3-manylinux_2_17_x86_64.manylinux2014_x86_64.whl`

The SHA-256 of the sorted, newline-terminated UTF-8 member list is `9d40362e370c7b064bd644b7014c80877dbe0e37fefee5c8071b75088d2559f5`. To generate and inspect the complete list, run these commands from the migration sample directory.

```bash
python examples/prepare.py success --out work/success
cat work/success/archive-contents.txt
```

[Application script](success_model.py) · [Build and replay commands](../README.md#prepare-and-replay-a-sample)
