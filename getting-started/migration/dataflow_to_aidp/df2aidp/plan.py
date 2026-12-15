"""Combine artifact eligibility, conflicting providers and target dependencies into a plan."""

import re
import tempfile
from collections import Counter, defaultdict, deque
from pathlib import PurePosixPath
from zipfile import BadZipFile, ZipFile

from packaging.markers import UndefinedComparison, UndefinedEnvironmentName
from packaging.utils import canonicalize_name
from packaging.version import Version

from .archive import ArchiveBudget, ArchiveLimitError, ArchivePlatformError, Index, check_archive_platform, inventory, stream_digest
from .notebook import recipe_digest
from .source import SESSION_TIME_ZONE


ACTIONS = {"reuse": "Reuse", "reconstruct": "Reconstruct", "needs_build": "Needs a compatible build",
           "review": "Needs review"}
USABLE = {"reuse", "reconstruct"}


def matches_wheel(lib, wheel):
    # A published wheel can itself ship bytecode. Compare those bytes too, while keeping
    # installer-generated caches out of reconstructed wheels and the payload comparison.
    shipped_cache = {p: digest for p, digest in lib.cached_bytecode.items() if p in wheel.payload}
    expected = {**lib.payload, **shipped_cache, **lib.regenerated_bytecode}
    return lib.verified and Version(lib.version) == Version(wheel.version) and expected == wheel.payload


def reconcile(libraries):
    groups = defaultdict(list)
    for lib in libraries:
        if lib.kind != "file":
            groups[canonicalize_name(lib.name)].append(lib)
    kept = []
    for name, group in groups.items():
        if len(group) == 1:
            kept.extend(group)
            continue
        wheels = [lib for lib in group if lib.kind == "wheel" and lib.action == "reuse"]
        if (wheels and len({lib.sha256 for lib in group if lib.kind == "wheel"}) == 1
                and all(matches_wheel(lib, wheels[0]) for lib in group)):
            winner = wheels[0]
            others = ", ".join(lib.path for lib in group if lib is not winner)
            winner.reason += f" Matching payload also present at {others}."
            kept.append(winner)
        else:
            for lib in group:
                if lib.action in USABLE:
                    lib.action, lib.reason = "review", f"Multiple providers for {name}. Select and verify the intended package."
            kept.extend(group)

    destinations = {}
    for lib in [entry for entry in kept if entry.action in USABLE]:
        for path in lib.payload:
            parts = PurePosixPath(path).parts
            if parts[0].endswith(".dist-info"):
                continue
            if parts[0].endswith(".data"):
                if len(parts) < 3 or parts[1] not in ("purelib", "platlib"):
                    continue
                path = "/".join(parts[2:])
            other = destinations.setdefault(path, lib)
            if other is not lib:
                reason = f"Both {lib.name} and {other.name} install {path!r}. Resolve the overlapping providers."
                lib.action, lib.reason = "review", reason
                other.action, other.reason = "review", reason
    return kept + [lib for lib in libraries if lib.kind == "file"]


def dependency_findings(libraries, target, dependencies, notebook_artifacts=None):
    available = {canonicalize_name(lib.name): lib for lib in libraries if lib.action in USABLE}
    issues = set()
    # Workbench resolves into a fresh notebook directory. Only the dependencies
    # reachable from a staged wheel need an artifact for its offline installer.
    pending = deque((name, "", notebook_artifacts is not None and not lib.runtime_match)
                    for name, lib in available.items())
    visited = set()
    while pending:
        name, extra, installing = pending.popleft()
        if (name, extra, installing) in visited:
            continue
        visited.add((name, extra, installing))
        lib = available[name]
        for req in lib.requirements:
            if req.marker:
                # Marker.evaluate fills omitted values from the local host. Require the
                # target values for every platform-dependent variable in the expression.
                words = re.findall(r'"[^"]*"|\b\w+\b', str(req.marker))
                missing = {"platform_release", "platform_version", "platform_machine"}.intersection(words) - target.environment.keys()
                if missing:
                    issues.add(f"{lib.name} requires target {', '.join(sorted(missing))} to evaluate the marker for {req.name}.")
                    continue
                try:
                    applies = req.marker.evaluate(environment={**target.environment, "extra": extra})
                except (UndefinedComparison, UndefinedEnvironmentName, KeyError):
                    issues.add(f"Review the unsupported dependency marker for {lib.name} dependency {req.name}.")
                    continue
                if not applies:
                    continue
            key = canonicalize_name(req.name)
            version = available[key].version if key in available else target.provided.get(key)
            if req.url:
                issues.add(f"{lib.name} uses a direct reference to {req.name}. Verify its pinned artifact.")
            elif not version or not req.specifier.contains(version, prereleases=True):
                found = f"found {version}" if version else "missing"
                issues.add(f"{lib.name} requires {req.name}{req.specifier} ({found}). Supply a compatible wheel or a verified runtime provider.")
            elif req.extras and key not in available:
                issues.add(f"Verify extras {', '.join(sorted(req.extras))} for runtime-provided {req.name}.")
            elif key in available:
                dependency = available[key]
                if not dependency.runtime_match:
                    dependencies[name].add(key)
                elif installing:
                    action = notebook_artifacts[dependency.path]
                    if action not in USABLE:
                        issues.add(f"Supply a compatible {key} wheel in the archive for the offline notebook installation of {name}.")
                    elif not dependency.installer_action:
                        dependency.installer_action = action
                        dependency.reason += " Stage its pinned wheel for the offline notebook installer."
                extras = {canonicalize_name(item) for item in req.extras}
                undeclared = extras - dependency.extras
                if undeclared:
                    issues.add(f"{req.name} does not declare requested extras {', '.join(sorted(undeclared))}.")
                pending.extend((key, item, installing) for item in ["", *sorted(extras - undeclared)])
            elif installing:
                issues.add(f"Supply a compatible {key} wheel in the archive for the offline notebook installation of {name}.")
    return issues


def assess_archive(zipped, target, library_scope="cluster"):
    budget = ArchiveBudget()
    index = Index(zipped, budget)
    libraries = inventory(index, target, budget)
    jar_issues = set()
    for member, pin in target.provided_jars.items():
        entry = next((lib for lib in libraries if lib.path == member and lib.kind == "file"), None)
        if entry is None:
            jar_issues.add(f"Reviewed JAR {member} is missing or owned by another distribution.")
            continue
        with tempfile.TemporaryFile() as spool:
            with zipped.open(index.files[member]) as stream:
                actual = stream_digest(stream, copy=spool)[1]
            if actual != pin["sha256"]:
                jar_issues.add(f"Reviewed JAR {member} differs from the pinned SHA-256.")
                continue
            spool.seek(0)
            try:
                with ZipFile(spool) as jar:
                    inner = Index(jar, budget)
                    resource = pin["class_name"].replace(".", "/") + ".class"
                    with jar.open(inner.files[resource]) as bytecode:
                        if bytecode.read(4) != b"\xca\xfe\xba\xbe":
                            raise ValueError("Invalid JVM class file")
            except (BadZipFile, KeyError, ValueError) as exc:
                jar_issues.add(f"Cannot verify {pin['class_name']} inside {member}: {exc}")
                continue
        libraries.remove(entry)  # The target snapshot records this cluster dependency separately from pip.
    notebook_artifacts = {lib.path: lib.action for lib in libraries} if library_scope == "notebook" else None
    for lib in libraries:
        key = canonicalize_name(lib.name)
        if lib.verified and lib.runtime_match:
            lib.action, lib.reason = "reuse", f"Use target-provided {lib.name} {lib.version} declared in the target profile."
        elif (library_scope == "cluster" and lib.kind == "wheel" and lib.action == "reuse"
              and any(path.lower().endswith(".pth") for path in lib.payload)):
            lib.action, lib.reason = "review", "Wheel contains a .pth startup file. Review it before installing on shared compute."
        elif lib.kind != "file" and key in {"pyspark", "py4j"}:
            lib.action, lib.reason = "review", f"Reconcile bundled {lib.name} with the Spark runtime's provided version."
        elif lib.action in USABLE and key in target.provided and library_scope == "cluster":
            lib.action, lib.reason = "review", f"Target provides {key} {target.provided[key]}. Resolve the conflict with {lib.version}."
    libraries = sorted(reconcile(libraries), key=lambda lib: (canonicalize_name(lib.name), lib.path))
    dependencies = {canonicalize_name(lib.name): set() for lib in libraries}
    issues = dependency_findings(libraries, target, dependencies, notebook_artifacts)
    return index, libraries, issues | jar_issues, dependencies


def build_plan(source, target, archive_path, unsupported, findings, library_scope="cluster"):
    libraries = []
    archive = None
    issues = set(findings)
    if source.get("launch", {}).get("issue"):
        issues.add(source["launch"]["issue"])
    if not source.get("script"):
        issues.add("Supply --script when planning to pin the original Python entry point before deployment.")
    for member, pin in target.provided_jars.items():
        if pin["spark_version"] != source.get("spark_version"):
            issues.add(f"Reviewed JAR {member} requires a source run on Spark {pin['spark_version']}.")
    if not unsupported and archive_path is not None:
        with archive_path.open("rb") as file:
            _, digest, _ = stream_digest(file)
            archive = {"sha256": digest}
            file.seek(0)
            with ZipFile(file) as zipped:
                try:
                    check_archive_platform(zipped, source.get("archive_selection"))
                    _, libraries, archive_issues, _ = assess_archive(zipped, target, library_scope)
                    issues.update(archive_issues)
                except (ArchiveLimitError, ArchivePlatformError) as exc:
                    archive["inspection"] = "incomplete"
                    issues.add(str(exc))
    counts = Counter(lib.action for lib in libraries)
    status = "ready"
    if unsupported:
        status = "unsupported"
        issues.update(unsupported)
    elif issues or counts["needs_build"] or counts["review"]:
        status = "needs_input"
    zone = source.get("spark_configuration", {}).get(SESSION_TIME_ZONE)
    return {
        "schema_version": 1, "scope": "archive_libraries", "status": status,
        **({"library_scope": "notebook", "notebook_recipe_sha256": recipe_digest(zone)} if library_scope == "notebook" else {}),
        "source": source, "archive": archive, "target": target.as_dict(),
        "required_spark_checks": [SESSION_TIME_ZONE] if zone is not None else [],
        "summary": {key: counts[key] for key in ACTIONS},
        "libraries": [lib.report() for lib in libraries], "findings": sorted(issues),
    }


def text_report(plan):
    target = plan["target"]
    profile = "portable tags only" if target["supported_tags"] is None else "explicit target tags"
    lines = [f"Archive dependency plan: {plan['status']}",
             f"Target: Linux CPython {target['python_version']} ({profile})"]
    if plan.get("library_scope") == "notebook":
        lines.append("Notebook task with notebook-scoped wheel installation")
    selection = plan["source"].get("archive_selection")
    if selection and plan["source"]["archive_uri"]:
        lines.append(f"Selected {selection['architecture'].upper()} archive: {plan['source']['archive_uri']}")
    if (plan.get("archive") or {}).get("deployment_uri"):
        lines.append(f"Deployment archive: {plan['archive']['deployment_uri']}")
    for member, pin in target.get("provided_jars", {}).items():
        lines.append(f"Reviewed cluster JAR {member} (Spark {pin['spark_version']}, Scala {pin['scala_binary']}) "
                     f"at {pin['workspace_path']}, SHA-256 {pin['sha256']}")
    zone = plan["source"].get("spark_configuration", {}).get(SESSION_TIME_ZONE)
    if zone is None:
        lines.append(f"{SESSION_TIME_ZONE} is unspecified. Set check_session_time_zone in the case to compare runtime defaults.")
    elif plan.get("library_scope") == "notebook":
        lines.append(f"Apply will set {SESSION_TIME_ZONE} = {zone} in the notebook. Verify will compare the two workload sessions.")
    else:
        lines.append(f"{SESSION_TIME_ZONE} = {zone} in the source submission. Verify will compare the two workload sessions.")
    incomplete = (plan.get("archive") or {}).get("inspection") == "incomplete"
    if incomplete:
        lines.append("Archive inspection is incomplete. Library compatibility is undetermined.")
    else:
        for key, label in ACTIONS.items():
            lines.append(f"\n{label} ({plan['summary'][key]})")
            for lib in plan["libraries"]:
                if lib["action"] == key:
                    name = lib["name"] + ("==" + lib["version"] if lib["version"] else "")
                    lines.append(f"  {name}  {lib['path']}")
                    if key == "reconstruct":
                        lines.append(f"    Wheel: {lib['wheel']}")
                    lines.append(f"    {lib['reason']}")
    if plan["findings"]:
        lines.append("\nFindings")
        lines.extend("  " + item for item in plan["findings"])
    return "\n".join(lines)
