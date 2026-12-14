# Success model archive inventory

The archive contains 16,040 files for CPython 3.11 on Linux AMD64. The script imports the public `oci.log_analytics.models.Success` class and uses the SDK to serialize each message locally. The complete inventory lists every ZIP member by path, including the installed SDK modules and distribution metadata. [Entry script](success_model.py) · [Complete file list, gzip text](archive-contents.txt.gz)

| What the planner uses | Pinned distributions |
| --- | --- |
| Two original Linux AMD64 wheels under `python/lib/user/` | `cffi==2.0.0`, `cryptography==44.0.3` |
| Eight pure-Python wheels reconstructed from `python/lib/python3.11/site-packages/` | `oci==2.160.2`, `certifi==2025.8.3`, `circuitbreaker==2.1.3`, `pycparser==2.23`, `pyOpenSSL==24.3.0`, `python-dateutil==2.9.0.post0`, `pytz==2025.2`, `six==1.17.0` |

Read the list from the migration sample directory with `gzip -dc examples/success/archive-contents.txt.gz | less`. Building the example also writes the uncompressed list beside its ZIP and checks every path against this inventory. [Build and replay commands](../README.md#prepare-and-replay-a-sample) · [Public release files and hashes](../public-releases.json)
