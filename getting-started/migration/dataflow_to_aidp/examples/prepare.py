"""Build a sample Data Flow archive, list its members, and write local planning inputs.

See [worked examples and archive inventories](README.md) for the application
script, input and expected output for each recipe.
"""

import argparse
import errno
import gzip
import hashlib
import json
import os
import shutil
import tempfile
from pathlib import Path
from urllib.request import urlopen
from zipfile import ZIP_DEFLATED, ZIP_STORED, ZipFile, ZipInfo

from orders.build_archive import SITE, installed_files


HERE = Path(__file__).resolve().parent
CASES = json.loads((HERE / "workloads.json").read_text())
RELEASES = json.loads((HERE / "public-releases.json").read_text())


def digest(path):
    checksum = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            checksum.update(block)
    return checksum.hexdigest()


def asset(key, cache, offline):
    release = RELEASES[key]
    path = cache / release["filename"]
    if not path.exists():
        if offline:
            raise ValueError(f"Missing pinned release in the offline cache: {path.name}")
        cache.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=cache) as tmp:
            download = Path(tmp) / path.name
            with urlopen(release["url"], timeout=90) as source, download.open("wb") as dest:
                shutil.copyfileobj(source, dest)
            if digest(download) != release["sha256"]:
                raise ValueError(f"Downloaded bytes differ from the release hash for {path.name}")
            try:
                os.link(download, path)
            except FileExistsError:
                pass  # Another builder populated the shared cache.
    if digest(path) != release["sha256"]:
        raise ValueError(f"Cached bytes differ from the release hash for {path.name}")
    return path


def member(archive, name, data, compression=ZIP_DEFLATED):
    if name in archive.NameToInfo:
        raise ValueError(f"Two packages would supply {name}")
    info = ZipInfo(name, date_time=(2020, 1, 1, 0, 0, 0))
    info.create_system = 3
    info.external_attr = 0o100644 << 16
    archive.writestr(info, data, compress_type=compression)


def add_wheel(archive, wheel):
    with ZipFile(wheel) as release:
        for name in sorted(release.namelist()):
            if not name.endswith("/"):
                member(archive, SITE + name, release.read(name))
    if not wheel.name.endswith("-none-any.whl"):
        member(archive, "python/lib/user/" + wheel.name, wheel.read_bytes(), ZIP_STORED)


def write_archive(case, path, cache, offline):
    recipe = CASES[case]
    with ZipFile(path, "x") as archive:
        member(archive, "version.txt", b"3\n")
        for key in recipe["packages"]:
            add_wheel(archive, asset(key, cache, offline))
        extra = {}
        if case == "random-forest":
            helper = HERE / "random_forest" / "sample_forest_features.py"
            extra = installed_files(helper.stem, "1.0.0", {helper.name: helper.read_bytes()})
        if case == "graphframes":
            jar = asset("graphframes-jar", cache, offline)
            license_file = asset("graphframes-license", cache, offline)
            member(archive, "java/" + jar.name, jar.read_bytes(), ZIP_STORED)
            with ZipFile(jar) as release:
                wrapper = {name: release.read(name) for name in release.namelist()
                           if name.startswith("graphframes/") and name.endswith(".py")}
            wrapper["graphframes-0.8.3+spark35.dist-info/LICENSE"] = license_file.read_bytes()
            extra = installed_files("graphframes", "0.8.3+spark35", wrapper, ["numpy>=1.20"])
        for name, data in sorted(extra.items()):
            member(archive, SITE + name, data)
        return sorted(archive.namelist())


def write_inputs(case, directory):
    recipe = CASES[case]
    script = Path(recipe["script"]).name
    source = "oci://sample-source@example/" + case
    original = "oci://sample-reference@example/" + case
    input_uri = f"oci://sample-input@example/{case}/{Path(recipe['input']).name}"
    arguments = ["--input", input_uri, "--output", original, *recipe.get("arguments", [])]
    run = {"data": {"id": "sample-run-" + case, "application-id": "sample-app-" + case,
                    "language": "PYTHON", "type": "BATCH", "lifecycle-state": "SUCCEEDED", "spark-version": "3.5.0",
                    "file-uri": f"{source}/{script}", "archive-uri": source + "/archive.zip", "arguments": arguments}}
    target = {"python_version": "3.11.0", "platform_machine": "x86_64", "provided_packages": {},
              "supported_tags": ["cp311-cp311-manylinux_2_17_x86_64", "cp311-cp311-manylinux_2_28_x86_64",
                                 "cp39-abi3-manylinux_2_17_x86_64"]}
    if case == "graphframes":
        jar = RELEASES["graphframes-jar"]
        target["provided_jars"] = {"java/" + jar["filename"]: {
            "workspace_path": "/Workspace/Shared/sample-libraries/" + jar["filename"], "sha256": jar["sha256"],
            "spark_version": "3.5.0", "scala_binary": "2.12", "class_name": "org.graphframes.GraphFrame",
        }}
    parity = {"test_root": "oci://sample-test@example/" + case, "imports": recipe["imports"],
              "outputs": [{"name": "result", "format": "parquet", "argument_index": 3, "reference": original}]}
    for name, value in [("run", run), ("target", target), ("parity", parity)]:
        (directory / (name + ".json")).write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")


def prepare(case, out, cache, offline=False):
    out.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=out.parent) as tmp:
        stage = Path(tmp) / "sample"
        stage.mkdir()
        names = write_archive(case, stage / "archive.zip", cache, offline)
        inventory = HERE / CASES[case]["inventory"]
        open_inventory = gzip.open if inventory.suffix == ".gz" else open
        with open_inventory(inventory, "rt", encoding="utf-8") as source:
            if names != source.read().splitlines():
                raise ValueError(f"Built ZIP members differ from the published inventory {inventory.name}")
        (stage / "archive-contents.txt").write_text("\n".join(names) + "\n", encoding="utf-8")
        write_inputs(case, stage)
        try:
            stage.rename(out)
        except OSError as exc:
            if exc.errno not in (errno.EEXIST, errno.ENOTEMPTY) or not out.is_dir():
                raise
            for generated in stage.iterdir():
                existing = out / generated.name
                if not existing.is_file() or digest(existing) != digest(generated):
                    raise ValueError(f"Choose a fresh output directory. {existing} differs from this build.") from exc
    print(f"{case}: {len(names)} archive members in {out / 'archive-contents.txt'}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("case", choices=CASES)
    parser.add_argument("--out", type=Path, required=True, help="A separate directory for this case")
    parser.add_argument("--assets", type=Path, default=Path("work/downloads"), help="Cache of pinned release files")
    parser.add_argument("--offline", action="store_true", help="Use an already populated cache")
    args = parser.parse_args()
    prepare(args.case, args.out, args.assets, args.offline)
