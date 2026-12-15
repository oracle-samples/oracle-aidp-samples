"""Small OCI-signed adapter for the public AIDP Workbench REST API."""

import hashlib
import os
from contextlib import closing, nullcontext
from pathlib import Path
from urllib.parse import quote


class ServiceError(ValueError):
    def __init__(self, status, operation, request_id):
        self.status = status
        super().__init__(f"AIDP {operation} returned HTTP {status} (request {request_id}).")


def signing_profile(profile):
    import oci

    try:
        config = oci.config.from_file(os.environ.get("OCI_CLI_CONFIG_FILE", "~/.oci/config"),
                                      profile_name=profile or os.environ.get("OCI_CLI_PROFILE", "DEFAULT"))
        if config.get("security_token_file"):
            token = Path(config["security_token_file"]).expanduser().read_text().strip()
            key = oci.signer.load_private_key_from_file(config["key_file"], config.get("pass_phrase"))
            signer = oci.auth.signers.SecurityTokenSigner(token, key)
        else:
            signer = oci.signer.Signer(config["tenancy"], config["user"], config["fingerprint"],
                                       config["key_file"], pass_phrase=config.get("pass_phrase"))
    except (oci.exceptions.ClientError, KeyError, OSError, ValueError) as exc:
        raise ValueError("Could not load the OCI signing profile. Check its API key or session token.") from exc
    return config, signer


def connect(destination, profile):
    try:
        import oci
        import requests
    except ImportError as exc:
        raise ValueError("Install the cloud client with python -m pip install '.[apply]' from the Data Flow migration sample directory.") from exc
    config, signer = signing_profile(profile)
    region = destination.get("region") or os.environ.get("OCI_CLI_REGION") or config.get("region")
    if not region:
        raise ValueError("Set --region, deployment.region, OCI_CLI_REGION or a region in the OCI profile.")
    endpoint = oci.regions.endpoint_for("aidp", region=region,
                                       service_endpoint_template="https://aidp.{region}.oci.{secondLevelDomain}")
    session = requests.Session()
    session.auth = signer
    return Workbench(session, endpoint, destination)


class Workbench:
    def __init__(self, session, endpoint, destination):
        self.session = session
        instance = quote(destination["instance_id"], safe="")
        workspace = quote(destination["workspace_key"], safe="")
        self.base = f"{endpoint}/20260430/aiDataPlatforms/{instance}/workspaces/{workspace}"
        self.cluster_path = "/clusters/" + quote(destination["cluster_key"], safe="")

    def close(self):
        self.session.close()

    def request(self, method, path, *, allowed=(), **kwargs):
        response = self.session.request(method, self.base + path, timeout=(10, 120),
                                        allow_redirects=False, **kwargs)
        if response.status_code not in allowed and not 200 <= response.status_code < 300:
            with closing(response):
                raise ServiceError(response.status_code, f"{method} {path}", response.headers.get("opc-request-id", "?"))
        return response

    def items(self, path, **params):
        items = []
        pages = set()
        while True:
            with closing(self.request("GET", path, params=dict(params))) as response:
                page = response.json().get("items")
                if not isinstance(page, list) or any(not isinstance(row, dict) for row in page):
                    raise ValueError(f"Invalid AIDP collection at {path}.")
                items.extend(page)
                token = response.headers.get("opc-next-page")
            if not token:
                return items
            if token in pages:
                raise ValueError(f"Repeated AIDP pagination token at {path}.")
            pages.add(token)
            params["page"] = token

    def get_cluster(self):
        with closing(self.request("GET", self.cluster_path)) as response:
            return response.json()

    def libraries(self):
        return self.items(self.cluster_path + "/libraries")

    def install(self, paths):
        patches = [{"operation": "INSTALL", "type": "WORKSPACE_FILE", "path": path} for path in paths]
        with closing(self.request("PATCH", self.cluster_path + "/libraries", json={"items": patches})) as response:
            return response.headers.get("aidp-async-operation-key")

    def restart(self, token):
        with closing(self.request("POST", self.cluster_path + "/actions/restart", json={},
                                  headers={"opc-retry-token": token})) as response:
            return response.headers.get("aidp-async-operation-key")

    def object_info(self, path):
        with closing(self.request("GET", "/objects/" + quote(path, safe=""), stream=True, allowed=(404,))) as response:
            if response.status_code == 404:
                return None
            kind = response.headers.get("type", "").upper()
            digest = hashlib.sha256()
            if kind in {"FILE", "NOTEBOOK"}:
                for chunk in response.iter_content(1024 * 1024):
                    digest.update(chunk)
                return kind, digest.hexdigest()
            return kind, None

    def ensure_object(self, path, artifact=None):
        kind = "NOTEBOOK" if path.endswith(".ipynb") else "FILE"
        expected = (kind, artifact.sha256) if artifact else ("FOLDER", None)
        found = self.object_info(path)
        if found is None:
            token = hashlib.sha256((self.base + "/" + path + str(expected)).encode()).hexdigest()
            headers = {"path": path, "type": "FILE" if artifact else "FOLDER", "content-type": "application/octet-stream",
                       "is-overwrite": "false", "is-upload-file-base64-encoded": "false", "opc-retry-token": token}
            with artifact.path.open("rb") if artifact else nullcontext(b"") as data:
                with closing(self.request("POST", "/objects", headers=headers, data=data, allowed=(409,))):
                    pass
            found = self.object_info(path)
        if found != expected:
            raise ValueError(f"Workspace object {path!r} has a different type or SHA-256.")

    def read_notebook(self, path, expected_hash):
        with closing(self.request("GET", "/objects/" + quote(path, safe=""), stream=True)) as response:
            data = b"".join(response.iter_content(1024 * 1024))
            if response.headers.get("type", "").upper() != "NOTEBOOK" or hashlib.sha256(data).hexdigest() != expected_hash:
                raise ValueError("The applied notebook differs from the release.")
            return data

    def find_job(self, name):
        matches = [job for job in self.items("/jobs", displayName=name) if job.get("name") == name]
        if len(matches) > 1:
            raise ValueError(f"Several AIDP jobs have the release name {name!r}.")
        if matches and not matches[0].get("key"):
            raise ValueError("AIDP returned a job without a key.")
        return matches[0]["key"] if matches else None

    def get_job(self, key):
        with closing(self.request("GET", "/jobs/" + quote(key, safe=""))) as response:
            return response.json()

    def create_job(self, spec, token):
        with closing(self.request("POST", "/jobs", json=spec, headers={"opc-retry-token": token})) as response:
            key = response.json().get("key")
            if not isinstance(key, str) or not key:
                raise ValueError("AIDP accepted job creation without returning a job key. Rerun apply to reconcile.")
            return key

    def create_run(self, job_key, token):
        with closing(self.request("POST", "/jobRuns", json={"jobKey": job_key},
                                  headers={"opc-retry-token": token})) as response:
            run = response.json()
            if run.get("jobKey") != job_key or not isinstance(run.get("key"), str) or not run["key"]:
                raise ValueError("AIDP returned an unidentified job run. Rerun verify to reconcile it.")
            return run["key"]

    def get_run(self, key):
        with closing(self.request("GET", "/jobRuns/" + quote(key, safe=""))) as response:
            return response.json()

    def get_task_run(self, key):
        with closing(self.request("GET", "/taskRuns/" + quote(key, safe=""))) as response:
            return response.json()

    def fetch_output(self, task_key, output_key):
        path = "/taskRuns/" + quote(task_key, safe="") + "/actions/fetchOutput"
        with closing(self.request("POST", path, json={"outputKey": output_key} if output_key else {})) as response:
            return response.json()
