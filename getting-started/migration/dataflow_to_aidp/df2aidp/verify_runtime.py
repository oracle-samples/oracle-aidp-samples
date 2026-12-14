"""Standalone AIDP Python task for the import gate and distributed output comparison."""

import base64
from email.parser import Parser
import hashlib
import importlib
import importlib.metadata as metadata
import json
import os
from pathlib import Path
import socket
import sys
import time
import zlib


def import_roots(dist):
    declared = (dist.read_text("top_level.txt") or "").splitlines()
    roots = {name for name in declared if name.isidentifier()}
    if not roots:
        for path in dist.files or ():
            if path.suffix not in {".py", ".so", ".pyd"}:
                continue
            name = path.parts[0] if len(path.parts) > 1 else path.name.split(".")[0]
            if name.isidentifier() and name != "__pycache__":
                roots.add(name)
    return sorted(roots)


class CompatibilityError(ValueError):
    """An observed node or distribution conflicts with this workload's requirements."""


def file_sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def runtime_file_match(dist, filename, module):
    # A kernel can import its runtime provider before the offline install. Compare
    # the actual file to the corresponding file in the hash-locked notebook wheel.
    active = Path(filename).resolve()
    prefix = module.replace(".", "/")
    for record in dist.files or ():
        relative = record.as_posix()
        if not (relative == prefix + "/__init__.py" or relative.startswith(prefix + ".")):
            continue
        if not active.as_posix().endswith("/" + relative):
            continue
        scoped = Path(dist.locate_file(record)).resolve()
        if Path(dist.locate_file("")).resolve() not in scoped.parents:
            continue
        live, wheel = file_sha256(active), file_sha256(scoped)
        if live == wheel:
            return {"runtime_path": str(active), "wheel_path": str(scoped), "runtime_sha256": live, "wheel_sha256": wheel}
    raise CompatibilityError(f"The active runtime file for {module} differs from the pinned notebook wheel")


def distribution_version(name, spec):
    try:
        dist = metadata.distribution(name)
    except metadata.PackageNotFoundError:
        if not spec.get("runtime"):
            raise
        module = (spec.get("modules") or [name.replace("-", "_")])[0].split(".")[0]
        return None, str(importlib.import_module(module).__version__)
    return dist, dist.version


def notebook_wheel_origin(dist, expected_digest):
    # This function also runs verbatim in the applied notebook, before running user code.
    import json
    from pathlib import Path

    path = Path(dist.locate_file("")).resolve()
    scope = next((parent for parent in path.parents if parent.parent == Path("/aidp/libraries/notebook-libraries")), None)
    if scope is None:
        raise ValueError(f"{dist.metadata['Name']} resolves outside the AIDP notebook environment: {path}")
    origin = json.loads(dist.read_text("direct_url.json") or "{}").get("archive_info", {})
    digest = origin.get("hashes", {}).get("sha256") or origin.get("hash", "").removeprefix("sha256=")
    if digest != expected_digest:
        raise ValueError(f"{dist.metadata['Name']} does not identify the staged wheel SHA-256")
    return {"distribution_path": str(path), "notebook_root": str(scope), "installed_wheel_sha256": digest}


def check_distribution(dist, spec, packages, environment, supported_tags, check):
    try:
        from packaging import requirements, specifiers, tags, utils
    except ImportError:
        from pip._vendor.packaging import requirements, specifiers, tags, utils

    python = environment["python_full_version"]
    if spec.get("wheel_sha256"):
        try:
            check.update(notebook_wheel_origin(dist, spec["wheel_sha256"]))
        except ValueError as exc:
            raise CompatibilityError(str(exc)) from exc
        if check["notebook_root"] != spec["notebook_root"]:
            raise CompatibilityError("The wheel belongs to a different notebook environment")
    rule = check["requires_python"] = dist.metadata.get("Requires-Python")
    if rule and not specifiers.SpecifierSet(rule).contains(python, prereleases=True):
        raise CompatibilityError(f"Requires Python {rule}, found {python}")

    planned = spec.get("wheel_tags")
    wheel = dist.read_text("WHEEL")
    if planned or wheel is not None:
        installed = {str(tag) for line in Parser().parsestr(wheel or "").get_all("Tag", [])
                     for tag in tags.parse_tag(line)}
        candidates = installed.intersection(planned) if planned else installed
        match = next((tag for tag in supported_tags if tag in candidates), None)
        if not match:
            raise CompatibilityError("No installed wheel tag matches the node and the selected artifact")
        check["compatible_tag"] = match

    dependencies = check["dependencies"] = {}
    for raw in dist.requires or ():
        req = requirements.Requirement(raw)
        if req.marker and not any(req.marker.evaluate({**environment, "extra": extra})
                                  for extra in ["", *spec.get("extras", [])]):
            continue
        name = utils.canonicalize_name(req.name)
        if req.url:
            raise CompatibilityError(f"Direct dependency {name} needs an attested artifact")
        try:
            _, found = distribution_version(name, packages.get(name, {}))
        except metadata.PackageNotFoundError:
            raise CompatibilityError(f"Missing dependency {name}{req.specifier}") from None
        dependencies[name] = found
        if not req.specifier.contains(found, prereleases=True):
            raise CompatibilityError(f"Requires {name}{req.specifier}, found {found}")


def node_imports(packages, expected_environment):
    try:
        from packaging import markers, tags, version
    except ImportError:
        from pip._vendor.packaging import markers, tags, version

    environment = markers.default_environment()
    mismatches = {key: {"expected": value, "observed": environment.get(key)}
                  for key, value in expected_environment.items() if environment.get(key) != value}
    supported_tags = tuple(map(str, tags.sys_tags())) if packages else ()
    checks = {}
    for name, spec in packages.items():
        check = checks[name] = {"version": None, "modules": [], "passed": False}
        try:
            dist, actual = distribution_version(name, spec)
            check["version"] = actual
            check["metadata_available"] = dist is not None
            if dist is None:
                modules = spec["modules"] or [name.replace("-", "_")]
            else:
                check_distribution(dist, spec, packages, environment, supported_tags, check)
                roots = import_roots(dist)
                modules = spec["modules"] or roots
                if roots and any(m.split(".")[0] not in roots for m in modules):
                    raise ValueError("module outside distribution")
            if not modules:
                check["error"] = "No import names found. Specify imports for this distribution."
                continue
            for module in modules:
                imported = importlib.import_module(module)
                if spec.get("wheel_sha256"):
                    root = os.path.realpath(check["distribution_path"])
                    filename = getattr(imported, "__file__", None)
                    locations = [filename] if filename else list(getattr(imported, "__path__", []))
                    paths = [os.path.realpath(str(p)) for p in locations]
                    check.setdefault("import_paths", {})[module] = paths
                    module_version = vars(imported).get("__version__")
                    if isinstance(module_version, str):
                        check.setdefault("module_versions", {})[module] = module_version
                    if not any(os.path.commonpath([root, p]) == root for p in paths):
                        if not spec.get("runtime") or not filename:
                            raise CompatibilityError(f"Import {module} resolves outside its installed distribution")
                        if ("." not in module and isinstance(module_version, str)
                                and version.Version(module_version) != version.Version(spec["version"])):
                            raise CompatibilityError(f"Expected runtime import {module} {spec['version']}, found {module_version}")
                        check.setdefault("runtime_file_matches", {})[module] = runtime_file_match(dist, filename, module)
                check["modules"].append(module)
            check["passed"] = version.Version(actual) == version.Version(spec["version"])
            if not check["passed"]:
                check["error"] = f"Expected version {spec['version']}, found {actual}"
        except CompatibilityError as exc:
            check["error"] = str(exc)
        except Exception as exc:
            check["error"] = type(exc).__name__
            if isinstance(exc, ImportError) and exc.name:
                check["error"] += " importing " + exc.name
    return {"host": socket.gethostname(), "python": environment["python_full_version"],
            "environment": environment, "environment_mismatches": mismatches, "packages": checks,
            "passed": not mismatches and all(item["passed"] for item in checks.values())}


def worker_partition(records, packages, environment):
    from pyspark import TaskContext
    ctx = TaskContext.get()
    yield (ctx.stageId(), ctx.taskAttemptId(), os.environ.get("SPARK_EXECUTOR_ID"), node_imports(packages, environment))


def scala_list(seq):
    iterator = seq.iterator()
    while iterator.hasNext():
        yield iterator.next()


def task_executors(sc, results):
    # Standalone executors may lack SPARK_EXECUTOR_ID. Match the real Spark task attempt rather than a PID or host.
    missing = {task for _, task, executor, _ in results if not executor}
    matched = {}
    if missing:
        stage = results[0][0]
        store = sc._jsc.sc().statusStore()
        for _ in range(5):
            attempt = store.lastStageAttempt(stage).attemptId()
            tasks = store.taskList(stage, attempt, len(results) * 2)
            matched.update((int(t.taskId()), str(t.executorId())) for t in scala_list(tasks))
            if missing.issubset(matched):
                break
            time.sleep(0.2)
    return matched


def probe_imports(sc, packages, environment):
    driver = node_imports(packages, environment)
    expected, workers = set(), {}
    for _ in range(5):
        expected.update(str(e) for e in scala_list(sc._jsc.sc().getExecutorIds()) if str(e) != "driver")
        partitions = max(2, sc.defaultParallelism * 2, len(expected) * 4)
        rows = sc.parallelize(range(partitions), partitions).mapPartitions(
            lambda records: worker_partition(records, packages, environment)).collect()
        matched = task_executors(sc, rows)
        for _, task, executor, checks in rows:
            key = executor or matched.get(task)
            if key and key != "driver" and (key not in workers or not checks["passed"]):
                workers[key] = checks
        expected.update(str(e) for e in scala_list(sc._jsc.sc().getExecutorIds()) if str(e) != "driver")
        if expected and expected.issubset(workers):
            break
    passed = bool(expected) and expected.issubset(workers) and driver["passed"] and all(n["passed"] for n in workers.values())
    return {"driver": driver, "executors": workers, "expected_executors": sorted(expected),
            "missing_executors": sorted(expected.difference(workers)), "passed": passed}


def dataset(spark, output, side):
    location, fmt = output[side], output["format"]
    if fmt == "table":
        return spark.read.table(location)
    reader = spark.read.format(fmt)
    if fmt == "csv":
        reader = reader.options(header=True, inferSchema=True)
    return reader.load(location)


def location_exists(spark, location):
    if location.startswith("oci://") or location.startswith("/"):
        sc = spark.sparkContext
        path = sc._jvm.org.apache.hadoop.fs.Path(location)
        return path.getFileSystem(sc._jsc.hadoopConfiguration()).exists(path)
    return spark.catalog.tableExists(location)


def check_sinks(spark, outputs):
    checks = {}
    for output in outputs:
        try:
            dataset(spark, output, "reference").schema
            exists = location_exists(spark, output["test"])
            checks[output["name"]] = "test sink already exists" if exists else "ready"
        except Exception as exc:
            checks[output["name"]] = "preflight failed: " + type(exc).__name__
    return checks


def comparable(frame):
    # Spark set operations reject MapType. Convert maps to sorted entries, including maps nested in arrays or structs.
    from pyspark.sql import functions as F, types as T

    def convert(col, dtype):
        if isinstance(dtype, T.MapType):
            entries = F.transform(F.map_entries(col), lambda e: F.struct(
                convert(e["key"], dtype.keyType).alias("key"), convert(e["value"], dtype.valueType).alias("value")))
            return F.sort_array(entries)
        if isinstance(dtype, T.ArrayType):
            return F.transform(col, lambda elem: convert(elem, dtype.elementType))
        if isinstance(dtype, T.StructType):
            fields = [convert(col[f.name], f.dataType).alias(f.name) for f in dtype.fields]
            return F.when(col.isNotNull(), F.struct(*fields))
        return col

    if '"type":"map"' not in frame.schema.json():
        return frame
    return frame.select(*[convert(F.col("`" + f.name.replace("`", "``") + "`"), f.dataType).alias(f.name)
                          for f in frame.schema.fields])


def compare_output(spark, output):
    left = dataset(spark, output, "reference")
    right = dataset(spark, output, "test")
    schema_matches = left.schema == right.schema
    left, right = left.persist(), right.persist()
    try:
        result = {"schema_matches": schema_matches, "reference_rows": left.count(), "test_rows": right.count(),
                  "passed": False}
        if not schema_matches:
            result.update(reference_schema=left.schema.jsonValue(), test_schema=right.schema.jsonValue())
            return result
        a, b = comparable(left), comparable(right)
        result.update(reference_only=a.exceptAll(b).count(), test_only=b.exceptAll(a).count())
        columns = output["partition_by"]
        if columns:
            lcounts, rcounts = a.groupBy(*columns).count(), b.groupBy(*columns).count()
            result["partition_count_differences"] = lcounts.exceptAll(rcounts).count() + rcounts.exceptAll(lcounts).count()
        result["passed"] = (result["reference_rows"] == result["test_rows"] and
                            result["reference_only"] == result["test_only"] == result.get("partition_count_differences", 0) == 0)
        return result
    finally:
        left.unpersist()
        right.unpersist()


def evidence_line(evidence):
    payload = json.dumps(evidence, separators=(",", ":")).encode()
    return "DF2AIDP_VERIFY_V1=" + base64.urlsafe_b64encode(zlib.compress(payload)).decode()


def loaded_jar(spark, class_name):
    jvm = spark.sparkContext._jvm
    loader = jvm.java.lang.Thread.currentThread().getContextClassLoader()
    cls = loader.loadClass(class_name)
    url = cls.getProtectionDomain().getCodeSource().getLocation()
    if url.getProtocol() != "file":
        raise ValueError(f"{class_name} did not load from a local JAR")
    stream = url.openStream()
    try:
        digest = jvm.org.apache.commons.codec.digest.DigestUtils.sha256Hex(stream)
    finally:
        stream.close()
    return {"class_name": cls.getName(), "sha256": digest, "spark_version": spark.version,
            "scala_binary": ".".join(jvm.scala.util.Properties.versionNumberString().split(".")[:2])}


def phase_result(spark, phase, config):
    evidence = {"attempt": config["attempt"], "phase": phase, "passed": False}
    try:
        if config.get("check_session_time_zone"):
            evidence["session_time_zone"] = spark.conf.get("spark.sql.session.timeZone")
        if phase == "probe":
            evidence.update(probe_imports(spark.sparkContext, config["packages"], config["environment"]))
            if config.get("provided_jars"):
                observed = evidence["jvm_libraries"] = {}
                for member, pin in config["provided_jars"].items():
                    observed[member] = loaded_jar(spark, pin["class_name"])
                    if any(value != pin[key] for key, value in observed[member].items()):
                        evidence["passed"] = False
            evidence["sinks"] = check_sinks(spark, config["outputs"])
            evidence["inputs"] = {str(i["argument_index"]): location_exists(spark, i["snapshot"]) for i in config["inputs"]}
            evidence["passed"] = (evidence["passed"] and all(s == "ready" for s in evidence["sinks"].values())
                                  and all(evidence["inputs"].values()))
        elif phase == "compare":
            comparisons = evidence["outputs"] = {}
            for output in config["outputs"]:
                try:
                    comparisons[output["name"]] = compare_output(spark, output)
                except Exception as exc:
                    comparisons[output["name"]] = {"passed": False, "error": type(exc).__name__}
            evidence["passed"] = all(result["passed"] for result in comparisons.values())
        else:
            raise ValueError("Unknown verification phase")
    except Exception as exc:
        evidence.update(passed=False, error=type(exc).__name__)
    return evidence


def main(phase, encoded):
    from pyspark.sql import SparkSession
    config = json.loads(base64.urlsafe_b64decode(encoded))
    evidence = phase_result(SparkSession.builder.getOrCreate(), phase, config)
    print(evidence_line(evidence), flush=True)
    if phase == "probe" and not evidence["passed"]:
        raise RuntimeError("Python environment, library, or test sink preflight failed")


if __name__ == "__main__":
    main(*sys.argv[1:])
