"""Build the dependency archive shared by orders.py and timestamps.py.

Package sample_pricing.py and sample_units.py with each distribution's METADATA,
WHEEL and RECORD. Include the original sample_units wheel in python/lib/user/.
archive-contents.txt lists the nine ZIP members. Submit each entry script and
its JSON input separately.
"""

import argparse
import base64
import csv
import hashlib
import io
import os
import tempfile
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo


HERE = Path(__file__).resolve().parent
SITE = "python/lib/python3.11/site-packages/"
VERSION = "1.0.0"
TAG = "py3-none-any"


def zip_bytes(files):
    output = io.BytesIO()
    with ZipFile(output, "w") as archive:
        for name, data in sorted(files.items()):
            member = ZipInfo(name, date_time=(2020, 1, 1, 0, 0, 0))
            member.create_system = 3
            member.external_attr = 0o100644 << 16
            archive.writestr(member, data, compress_type=ZIP_DEFLATED)
    return output.getvalue()


def distribution(module, requirements=()):
    dist_info = f"{module}-{VERSION}.dist-info"
    metadata = ["Metadata-Version: 2.1", "Name: " + module.replace("_", "-"),
                "Version: " + VERSION, "Requires-Python: >=3.9"]
    metadata.extend("Requires-Dist: " + item for item in requirements)
    files = {
        module + ".py": (HERE / (module + ".py")).read_bytes(),
        dist_info + "/METADATA": ("\n".join(metadata) + "\n").encode(),
        dist_info + "/WHEEL": f"Wheel-Version: 1.0\nRoot-Is-Purelib: true\nTag: {TAG}\n".encode(),
    }
    record = dist_info + "/RECORD"
    lines = io.StringIO(newline="")
    writer = csv.writer(lines)
    for path, data in sorted(files.items()):
        digest = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=").decode()
        writer.writerow([path, "sha256=" + digest, len(data)])
    writer.writerow([record, "", ""])
    files[record] = lines.getvalue().encode()
    return files


def build(destination):
    units = distribution("sample_units")
    pricing = distribution("sample_pricing", requirements=["sample-units==" + VERSION])
    members = {SITE + name: data for name, data in {**units, **pricing}.items()}
    members[f"python/lib/user/sample_units-{VERSION}-{TAG}.whl"] = zip_bytes(units)
    data = zip_bytes(members)
    destination.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=destination.parent) as scratch:
        staged = Path(scratch) / "archive.zip"
        staged.write_bytes(data)
        try:
            os.link(staged, destination)
        except FileExistsError:
            if destination.read_bytes() != data:
                raise ValueError(f"Choose a new output path. A different archive exists at {destination}.")
    return hashlib.sha256(data).hexdigest()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("destination", type=Path, help="Output path for the example archive.zip")
    print(build(parser.parse_args().destination))
