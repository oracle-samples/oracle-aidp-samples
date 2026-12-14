"""Read the Spark SQL session observation from each workload's own driver output."""

import base64
import gzip
import json
import re
import tempfile
from contextlib import closing, nullcontext

from .aidp import signing_profile
from .source import SESSION_TIME_ZONE


MARKER = "DF2AIDP_SESSION_TIME_ZONE="
REFERENCE_LOG = "spark_application_stdout.log.gz"


def observed_zone(lines):
    values = set()
    # Data Flow can prefix a stdout record with NUL-padded log metadata.
    records = (record for line in lines for record in line.split("\x00"))
    for record in records:
        line = record.strip()
        if line.startswith(MARKER):
            value = line[len(MARKER):]
            if not re.fullmatch(r"[A-Za-z0-9._/:+\-]{1,255}", value):
                raise ValueError(f"Invalid {SESSION_TIME_ZONE} observation in workload stdout.")
            values.add(value)
            if len(values) > 1:
                raise ValueError(f"The workload reported multiple effective values for {SESSION_TIME_ZONE}.")
    if not values:
        raise ValueError(f"Missing {MARKER} observation in workload stdout. Log spark.conf.get('{SESSION_TIME_ZONE}') "
                         "from the Spark session that computes the output.")
    return values.pop()


def zone_from_response(response):
    # iter_content also handles HTTP Content-Encoding. The stored log can itself be gzip.
    with tempfile.SpooledTemporaryFile(max_size=1024 * 1024) as contents:
        for chunk in response.iter_content(64 * 1024):
            contents.write(chunk)
        contents.seek(0)
        compressed = contents.read(2) == b"\x1f\x8b"
        contents.seek(0)
        with (gzip.GzipFile(fileobj=contents, mode="rb") if compressed else nullcontext(contents)) as log:
            return observed_zone(line.decode("utf-8", errors="replace") for line in log)


def reference_zone(run_id, profile, region):
    try:
        import oci
        import requests
    except ImportError as exc:
        raise ValueError("Install the OCI client with python -m pip install '.[apply]' from the Data Flow migration sample directory.") from exc

    config, signer = signing_profile(profile)
    if region:
        config["region"] = region
    client = oci.data_flow.DataFlowClient(config, signer=signer, retry_strategy=oci.retry.DEFAULT_RETRY_STRATEGY,
                                        timeout=(10, 45))
    try:
        with closing(client.get_run_log(run_id, REFERENCE_LOG).data) as response:
            return zone_from_response(response)
    except oci.exceptions.ServiceError as exc:
        raise ValueError(f"Data Flow could not read {REFERENCE_LOG} for the reference run (HTTP {exc.status}).") from exc
    except (OSError, EOFError, requests.RequestException, oci.exceptions.RequestException) as exc:
        raise ValueError(f"Could not read the Data Flow reference stdout ({type(exc).__name__}).") from exc


def python_stdout(output):
    if (not isinstance(output, dict) or output.get("isTruncated") or output.get("taskType") != "PYTHON_TASK"
            or not isinstance(output.get("data"), list)):
        raise ValueError("Missing or truncated AIDP Python workload output.")
    chunks = []
    for item in output["data"]:
        if not isinstance(item, dict):
            raise ValueError("Invalid AIDP Python task output.")
        value = item.get("value")
        if not isinstance(value, str) or item.get("compression"):
            continue
        if item.get("isBase64"):
            value = base64.b64decode(value, validate=True).decode()
        if item.get("type") == "APPLICATION_JSON":
            document = json.loads(value)
            result = document.get("output") if isinstance(document, dict) else None
            if not isinstance(result, dict):
                continue
            for block in result.get("data") or []:
                if not isinstance(block, dict) or str(block.get("type")).lower().replace("_", "/") != "text/plain":
                    continue
                fragment = block.get("value")
                if isinstance(fragment, str) and not block.get("compression"):
                    chunks.append(base64.b64decode(fragment, validate=True).decode() if block.get("isBase64") else fragment)
            value = result.get("text/plain", "")
        if isinstance(value, list) and all(isinstance(part, str) for part in value):
            value = "".join(value)
        if isinstance(value, str):
            chunks.append(value)
    return "\n".join(chunks)


def compare_workload_zone(check, stdout):
    try:
        check["aidp_effective"] = observed_zone(stdout.splitlines())
    except ValueError as exc:
        check.update(status="unavailable", reason=str(exc))
        return
    check.pop("reason", None)
    check["status"] = "match" if check["aidp_effective"] == check["reference_effective"] else "mismatch"
