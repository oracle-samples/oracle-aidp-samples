# Archive inventory for graphframes

The archive contains 931 files. Its installed Python distributions are `numpy==1.26.4`.

The builder also installs the GraphFrames Python binding from the matching release JAR.

The ZIP retains these artifacts under their original filenames.

- `java/graphframes-0.8.3-spark3.5-s_2.12.jar`
- `python/lib/user/numpy-1.26.4-cp311-cp311-manylinux_2_17_x86_64.manylinux2014_x86_64.whl`

The SHA-256 of the sorted, newline-terminated UTF-8 member list is `f6071df93214c35168485b5c6842fa8872b5348f6714df56601c003fb8bab468`. To generate and inspect the complete list, run these commands from the migration sample directory.

```bash
python examples/prepare.py graphframes --out work/graphframes
cat work/graphframes/archive-contents.txt
```

[Application script](graph_degrees.py) · [Build and replay commands](../README.md#prepare-and-replay-a-sample)
