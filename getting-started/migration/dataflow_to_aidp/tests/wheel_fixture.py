"""Build minimal wheel fixtures for the archive and notebook isolation tests."""

import base64
import csv
import hashlib
import io
from zipfile import ZIP_DEFLATED, ZipFile


def zip_bytes(files):
    result = io.BytesIO()
    with ZipFile(result, "w", ZIP_DEFLATED) as archive:
        for path, data in files.items():
            archive.writestr(path, data)
    return result.getvalue()


def distribution(name="orders_etl", version="1.4.0", tag="py3-none-any", requires=(), python=">=3.9", files=None, extras=()):
    directory = f"{name}-{version}.dist-info"
    contents = dict(files if files is not None else {name + "/__init__.py": b"raise RuntimeError('never import while planning')\n"})
    metadata = [f"Name: {name}", f"Version: {version}", f"Requires-Python: {python}"]
    metadata.extend("Requires-Dist: " + req for req in requires)
    metadata.extend("Provides-Extra: " + extra for extra in extras)
    contents[directory + "/METADATA"] = ("Metadata-Version: 2.1\n" + "\n".join(metadata) + "\n").encode()
    pure = "true" if tag.endswith("-none-any") else "false"
    contents[directory + "/WHEEL"] = f"Wheel-Version: 1.0\nRoot-Is-Purelib: {pure}\nTag: {tag}\n".encode()
    record = directory + "/RECORD"
    output = io.StringIO(newline="")
    writer = csv.writer(output)
    for path, data in contents.items():
        digest = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).decode().rstrip("=")
        writer.writerow((path, "sha256=" + digest, len(data)))
    writer.writerow((record, "", ""))
    contents[record] = output.getvalue().encode()
    return f"{name}-{version}-{tag}.whl", contents
