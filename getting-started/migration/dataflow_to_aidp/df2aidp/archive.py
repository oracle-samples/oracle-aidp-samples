"""Inspect archive members and distribution records without installing or importing code."""

import base64
import csv
import hashlib
import io
import re
import stat
import tempfile
from dataclasses import dataclass, field
from email import policy
from email.parser import BytesParser
from pathlib import PurePosixPath
from zipfile import BadZipFile, ZipFile

from packaging.requirements import InvalidRequirement, Requirement
from packaging.specifiers import SpecifierSet
from packaging.utils import canonicalize_name, parse_wheel_filename
from packaging.version import Version

from .target import wheel_tags


class ArchiveError(ValueError):
    """The archive as a whole cannot be inspected safely."""


class ArchiveLimitError(ArchiveError):
    """The ZIP inventory exceeds the supported assessment size."""


class ArchivePlatformError(ValueError):
    """The selected ZIP cannot be bound to the declared build platform."""


def check_archive_platform(zipped, selection):
    if not selection:
        return
    markers = [entry for entry in zipped.infolist() if str(PurePosixPath(entry.filename)) == "version.txt"]
    if len(markers) != 1 or markers[0].file_size > 1024 ** 2:
        raise ArchivePlatformError("The selected ZIP needs one root version.txt with its build_platform.")
    values = re.findall(rb"^build_platform[ \t]*=[ \t]*([^\s]+)[ \t\r]*$", zipped.read(markers[0]), re.MULTILINE)
    expected = "linux/" + selection["architecture"]
    if values != [expected.encode()]:
        raise ArchivePlatformError(f"The selected ZIP must declare build_platform={expected} in version.txt.")


@dataclass
class ArchiveBudget:
    remaining_members: int = 100_000
    remaining_bytes: int = 4 * 1024**3


def normalized_path(path):
    if (not path or len(path) > 4096 or path.count("/") >= 128 or path.startswith("/")
            or "\\" in path or re.search(r"[\x00-\x1f\x7f]", path) or ".." in path.split("/")):
        raise ValueError(f"Unsafe path {path!r}.")
    normalized = str(PurePosixPath(path))
    if re.match(r"^[a-zA-Z]:", normalized):
        raise ValueError(f"Unsafe path {path!r}.")
    return normalized


class Index:
    def __init__(self, archive, budget):
        self.archive = archive
        self.files = {}
        self.fingerprints = {}
        seen = set()
        directories = set()
        entries = archive.infolist()
        expanded_bytes = sum(entry.file_size for entry in entries)
        if len(entries) > budget.remaining_members:
            raise ArchiveLimitError(f"ZIP contains {len(entries):,} members with {budget.remaining_members:,} "
                                    "remaining in the 100,000-member archive inspection budget.")
        if expanded_bytes > budget.remaining_bytes:
            raise ArchiveLimitError(f"ZIP expands to {expanded_bytes:,} bytes with {budget.remaining_bytes:,} "
                                    "bytes remaining in the 4 GiB archive inspection budget.")
        budget.remaining_members -= len(entries)
        budget.remaining_bytes -= expanded_bytes
        for entry in entries:
            try:
                path = normalized_path(entry.orig_filename.removesuffix("/"))
            except ValueError as exc:
                raise ArchiveError(f"Invalid ZIP member: {exc}") from exc
            mode = stat.S_IFMT(entry.external_attr >> 16)
            if (path == "." and not entry.is_dir()) or path in seen or entry.flag_bits & 1:
                raise ArchiveError(f"Unsafe, duplicate or encrypted ZIP member {path!r}.")
            if mode not in (0, stat.S_IFDIR if entry.is_dir() else stat.S_IFREG):
                raise ArchiveError(f"Unsupported ZIP member type at {path!r}.")
            seen.add(path)
            if path == ".":
                continue
            directories.update(str(parent) for parent in PurePosixPath(path).parents)
            if not entry.is_dir():
                self.files[path] = entry
        conflicts = directories.intersection(self.files)
        if conflicts:
            raise ArchiveError(f"ZIP file is also a directory: {min(conflicts)!r}.")

    def read(self, path, limit=4 * 1024**2):
        entry = self.files.get(path)
        if entry is None:
            raise ValueError(f"Missing {path}.")
        if entry.file_size > limit:
            raise ValueError(f"{path} exceeds the metadata size limit.")
        return self.archive.read(entry)

    def metadata(self, path):
        return BytesParser(policy=policy.default).parsebytes(self.read(path), headersonly=True)

    def fingerprint(self, path, algorithm):
        key = (path, algorithm)
        if key not in self.fingerprints:
            with self.archive.open(self.files[path]) as stream:
                self.fingerprints[key] = stream_digest(stream, algorithm)
        return self.fingerprints[key]


def stream_digest(stream, algorithm="sha256", copy=None):
    digest = hashlib.new(algorithm)
    sha256 = digest if algorithm == "sha256" else hashlib.sha256()
    magic = b""
    for chunk in iter(lambda: stream.read(1024 * 1024), b""):
        if not magic:
            magic = chunk[:4]
        digest.update(chunk)
        if sha256 is not digest:
            sha256.update(chunk)
        if copy is not None:
            copy.write(chunk)
    return digest.digest(), sha256.hexdigest(), magic


def is_native(path, magic=b""):
    return (bool(re.search(r"(?:\.so(?:\.[0-9.]+)?|\.dll|\.dylib|\.pyd|\.exe|\.a|\.o)$", path, re.I))
            or magic in (b"\x7fELF", b"MZ\x90\x00", b"MZ\x00\x00")
            or magic in (b"\xcf\xfa\xed\xfe", b"\xfe\xed\xfa\xcf", b"\xce\xfa\xed\xfe", b"\xfe\xed\xfa\xce"))


@dataclass
class Library:
    path: str
    kind: str
    name: str = ""
    version: str = ""
    action: str = "needs_build"
    reason: str = ""
    sha256: str = ""
    wheel: str = ""
    requirements: list = field(default_factory=list)
    extras: set = field(default_factory=set)
    tags: set = field(default_factory=set)
    claims: set = field(default_factory=set, repr=False)
    script_members: set = field(default_factory=set, repr=False)
    payload: dict = field(default_factory=dict, repr=False)
    cached_bytecode: dict = field(default_factory=dict, repr=False)
    regenerated_bytecode: dict = field(default_factory=dict, repr=False)
    verified: bool = False
    runtime_match: bool = False
    installer_action: str = ""

    def report(self):
        result = {"path": self.path, "kind": self.kind, "name": self.name,
                  "version": self.version, "action": self.action, "reason": self.reason}
        if self.action == "reuse":
            result["provider"] = "target_runtime" if self.runtime_match else "archive_wheel"
        if self.installer_action:
            result["notebook_installer_action"] = self.installer_action
        if self.sha256:
            result["sha256"] = self.sha256
        if self.wheel:
            result["wheel"] = self.wheel
        if self.tags:
            result["tags"] = sorted(map(str, self.tags))
        if self.requirements:
            result["requires_dist"] = [r.name + " (direct reference)" if r.url else str(r) for r in self.requirements]
        return result


def dist_directories(files):
    dirs = set()
    for path in files:
        match = re.search(r"(?:^|/)[^/]+\.dist-info/", path)
        if match:
            dirs.add(path[:match.end() - 1])
    return sorted(dirs)


def bytecode_source(path):
    member = PurePosixPath(path)
    if member.parent.name == "__pycache__":
        module, separator, cache_tag = member.stem.partition(".")
        if separator and cache_tag:
            return str(member.parent.parent / (module + ".py"))
        return None
    return path[:-1]  # Legacy module.pyc beside module.py


def pip_bytecode_digest(first, second):
    # A shipped .pyc keeps its original hash row even when pip recompiles it
    # and adds an unhashed cache row. Only this pair has an unambiguous meaning.
    if first == ("", ""):
        checksum, size = second
    elif second == ("", ""):
        checksum, size = first
    else:
        return None
    match = re.fullmatch(r"sha256=([A-Za-z0-9_-]{43})", checksum)
    if match and size.isdecimal():
        return base64.urlsafe_b64decode(match[1] + "=").hex()
    return None


def read_records(index, root, directory, lib):
    record = directory + "/RECORD"
    data = index.read(root + record, limit=32 * 1024**2).decode("utf-8")
    rows = {}
    scripts = set()
    invalid_path = None
    for row in csv.reader(io.StringIO(data, newline=""), strict=True):
        if len(row) != 3:
            raise ValueError(f"Malformed row in {record}.")
        path, checksum, size = row
        # Pip records generated entry points relative to site-packages. Only match
        # that layout, and never read or reconstruct a file via a parent path.
        script = None
        if lib.kind == "installed" and path.startswith("../") and len(path) <= 4096 and path.count("/") < 128:
            script = re.fullmatch(r"((?:\.\./)+)((?:bin|Scripts)/[A-Za-z0-9_][A-Za-z0-9_.+-]*)", path)
        if script:
            if path in scripts:
                raise ValueError(f"Duplicate console-script RECORD row {path!r}.")
            scripts.add(path)
            parents = PurePosixPath(root).parts
            levels = script[1].count("/")
            if levels <= len(parents):
                member = str(PurePosixPath(*parents[:-levels], script[2]))
                if member in index.files:
                    lib.script_members.add(member)
            continue
        try:
            path = normalized_path(path)
        except ValueError as exc:
            invalid_path = exc
            continue  # Preserve ownership of the remaining ordinary files.
        if path in rows:
            digest = None
            if lib.kind == "installed" and path.endswith(".pyc") and path not in lib.regenerated_bytecode:
                digest = pip_bytecode_digest(rows[path], (checksum, size))
            if digest:
                lib.regenerated_bytecode[path] = digest
            else:
                invalid_path = ValueError(f"Ambiguous RECORD path {path!r}. Supply the original wheel.")
            continue
        if path == ".":
            invalid_path = ValueError("Invalid RECORD path '.'. Supply the original wheel.")
            continue
        lib.claims.add(path)
        rows[path] = (checksum, size)
    if invalid_path is not None:
        raise invalid_path
    if any(bytecode_source(path) not in rows for path in lib.regenerated_bytecode):
        raise ValueError("Pip-regenerated bytecode needs a matching source file in RECORD.")
    for required in ("METADATA", "WHEEL", "RECORD"):
        if directory + "/" + required not in rows:
            raise ValueError(f"{record} omits {required}.")
    return rows, bool(scripts)


def verify_payload(index, root, directory, rows, lib):
    installed = lib.kind == "installed"
    bookkeeping = {directory + "/" + name for name in ("INSTALLER", "REQUESTED", "direct_url.json")}
    restriction = ("Pip regenerated bytecode supplied by the distribution. Supply its original wheel."
                   if lib.regenerated_bytecode else "")
    for path, (checksum, size) in rows.items():
        if installed and path.endswith(".pyc") and bytecode_source(path) in rows:
            if path not in lib.regenerated_bytecode and root + path in index.files:
                lib.cached_bytecode[path] = index.fingerprint(root + path, "sha256")[1]
            continue
        entry = index.files.get(root + path)
        if entry is None:
            raise ValueError(f"RECORD lists missing file {path!r}. Supply the original wheel.")
        if path == directory + "/RECORD" or (installed and path in bookkeeping):
            continue
        algorithm, _, expected = checksum.partition("=")
        if algorithm not in {"sha256", "sha384", "sha512"} or (size and size != str(entry.file_size)):
            raise ValueError(f"Missing or invalid RECORD hash or size for {path!r}.")
        digest, sha256, magic = index.fingerprint(root + path, algorithm)
        if base64.urlsafe_b64encode(digest).decode().rstrip("=") != expected:
            raise ValueError(f"RECORD hash mismatch for {path!r}. Supply a verified wheel.")
        if installed and (path.endswith((".pth", ".pyc")) or is_native(path, magic)):
            restriction = f"Installed payload {path!r} needs an original target-compatible wheel or reviewed build."
        if all(t.platform == "any" for t in lib.tags) and is_native(path, magic):
            raise ValueError(f"Portable wheel metadata conflicts with native payload {path!r}.")
        lib.payload[path] = sha256
    return restriction


def inspect_distribution(index, root, directory, lib, target):
    stem = directory.removesuffix(".dist-info")
    dist_name, _, dist_version = stem.rpartition("-")
    lib.name, lib.version = dist_name or stem, dist_version
    metadata = index.metadata(root + directory + "/METADATA")
    name, version = metadata.get("Name", ""), metadata.get("Version", "")
    if not re.fullmatch(r"[A-Za-z0-9](?:[A-Za-z0-9._-]*[A-Za-z0-9])?", name) or not version:
        raise ValueError("Distribution METADATA needs a valid Name and Version.")
    if canonicalize_name(name) != canonicalize_name(dist_name) or Version(version) != Version(dist_version):
        raise ValueError("Distribution directory disagrees with METADATA name/version.")
    lib.name, lib.version = name, str(Version(version))
    try:
        lib.requirements = [Requirement(text) for text in metadata.get_all("Requires-Dist", [])]
    except InvalidRequirement as exc:
        raise ValueError("Invalid Requires-Dist in distribution METADATA.") from exc
    lib.extras = {canonicalize_name(extra) for extra in metadata.get_all("Provides-Extra", [])}
    wheel = index.metadata(root + directory + "/WHEEL")
    if wheel.get("Wheel-Version", "").split(".")[0] != "1":
        raise ValueError("Missing or unsupported Wheel-Version.")
    for value in wheel.get_all("Tag", []):
        lib.tags.update(wheel_tags(value))
    if not lib.tags:
        raise ValueError("Missing wheel compatibility tags.")
    pure = wheel.get("Root-Is-Purelib", "").lower()
    if pure not in ("true", "false"):
        raise ValueError("Missing or invalid Root-Is-Purelib.")
    if lib.kind == "wheel":
        lib.wheel = PurePosixPath(lib.path).name
        wheel_tags("-".join(lib.wheel[:-4].rsplit("-", 3)[-3:]))
        filename_name, filename_version, _, tags = parse_wheel_filename(lib.wheel)
        if (filename_name, filename_version, tags) != (canonicalize_name(name), Version(version), lib.tags):
            raise ValueError("Wheel filename disagrees with its distribution metadata or tags.")
    rows, has_scripts = read_records(index, root, directory, lib)
    if lib.kind == "installed":
        if any(root + directory + "/RECORD." + suffix in index.files for suffix in ("jws", "p7s")):
            raise ValueError("Signed distribution. Supply the original signed wheel.")
    else:
        omitted = index.files.keys() - rows.keys() - {directory + "/RECORD.jws", directory + "/RECORD.p7s"}
        if omitted:
            raise ValueError(f"Wheel RECORD omits {min(omitted)!r}.")
    restriction = verify_payload(index, root, directory, rows, lib)
    lib.verified = True
    python = SpecifierSet(metadata.get("Requires-Python", ""))
    provided = target.provided.get(canonicalize_name(name))
    lib.runtime_match = (provided is not None and Version(provided) == Version(version)
                         and python.contains(target.python, prereleases=True))
    if lib.kind == "installed" and (pure != "true" or any(t.platform != "any" or t.abi != "none" for t in lib.tags)):
        restriction = "Installed native/platform-specific distribution. Supply its target-compatible wheel."
    if has_scripts:
        restriction = "Pip recorded console scripts outside the install root. Supply the matching target-compatible wheel."
    if restriction:
        lib.reason = restriction
        return
    mismatch = target.compatibility(lib.tags, python)
    if mismatch:
        lib.action, lib.reason = mismatch
        return
    if lib.kind == "wheel":
        lib.action, lib.reason = "reuse", "Original wheel matches target tags and its RECORD verifies."
        if any(t.platform != "any" for t in lib.tags):
            lib.reason += " Verify native shared libraries on driver and workers."
    else:
        interpreters = ".".join(sorted({tag.interpreter for tag in lib.tags}))
        build = wheel.get("Build")
        if build and not re.fullmatch(r"[0-9][0-9a-zA-Z_.]*", build):
            raise ValueError("Invalid wheel build tag.")
        build_part = "-" + build if build else ""
        lib.wheel = f"{canonicalize_name(name).replace('-', '_')}-{lib.version}{build_part}-{interpreters}-none-any.whl"
        lib.action, lib.reason = "reconstruct", "Pure-Python installed files and package data verified against RECORD."


def inspect_wheel(index, path, lib, target, budget):
    with tempfile.TemporaryFile() as spool:
        with index.archive.open(index.files[path]) as stream:
            _, lib.sha256, _ = stream_digest(stream, copy=spool)
        spool.seek(0)
        with ZipFile(spool) as z:
            inner = Index(z, budget)
            dirs = [directory for directory in dist_directories(inner.files) if "/" not in directory]
            if len(dirs) != 1:
                raise ValueError("Expected one top-level .dist-info directory in the wheel.")
            inspect_distribution(inner, "", dirs[0], lib, target)


def inventory(index, target, budget):
    libraries = []
    owners = {}
    package_dirs = {}
    recognized = {"version.txt"}
    wheels = [path for path in index.files if path.lower().endswith(".whl")]
    directories = sorted(dist_directories(index.files), key=lambda path: (path.count("/"), path))
    for path in directories + sorted(wheels):
        is_wheel = path.lower().endswith(".whl")
        if path in owners or path + "/METADATA" in owners:
            continue  # A distribution may ship vendored metadata or a wheel as package data.
        lib = Library(path, "wheel" if is_wheel else "installed", PurePosixPath(path).name)
        libraries.append(lib)
        parent, _, directory = path.rpartition("/")
        root = parent + "/" if parent else ""
        try:
            if is_wheel:
                recognized.add(path)
                inspect_wheel(index, path, lib, target, budget)
            else:
                inspect_distribution(index, root, directory, lib, target)
        except ArchiveError:
            raise
        except (ValueError, BadZipFile, csv.Error, OSError, NotImplementedError) as exc:
            lib.reason = str(exc)
        if not is_wheel:
            for member in lib.script_members:
                owners.setdefault(member, []).append(lib)
            for member in lib.claims:
                owners.setdefault(root + member, []).append(lib)
                if "/" in member:
                    package_dirs.setdefault(root + member.split("/", 1)[0], {})[path] = lib
            package_dirs.setdefault(path, {})[path] = lib

    for path in sorted(owners):
        owners_here = owners[path]
        if len(owners_here) > 1:
            for lib in owners_here:
                lib.verified = False
                lib.action, lib.reason = "needs_build", f"Installed distributions both claim {path!r}."
    for path in sorted(index.files.keys() - owners.keys() - recognized):
        if path.endswith(".pyc") and bytecode_source(path) in owners:
            continue
        parent_dir, _, basename = path.rpartition("/")
        if parent_dir.endswith(".dist-info") and basename in ("INSTALLER", "REQUESTED", "direct_url.json"):
            continue
        for parent in PurePosixPath(path).parents:
            if str(parent) in package_dirs:
                for lib in package_dirs[str(parent)].values():
                    if lib.verified:
                        lib.verified = False
                        lib.action, lib.reason = "needs_build", f"Installed tree contains unrecorded file {path!r}."
                break
        else:
            with index.archive.open(index.files[path]) as stream:
                magic = stream.read(4)
            if is_native(path, magic):
                action, reason = "needs_build", "Unowned native library. Supply a compatible wheel or build."
            elif path.lower().endswith(".jar"):
                action, reason = "review", "Check this JVM library against the target Java, Scala and Spark versions."
            elif basename.lower() == "requirements.txt":
                action, reason = "review", "Dependency declarations need pinned wheels or verified runtime providers."
            else:
                action, reason = "review", "Package this unowned file in a wheel or stage it separately and update the workload."
            libraries.append(Library(path, "file", PurePosixPath(path).name, action=action, reason=reason))
    return libraries
