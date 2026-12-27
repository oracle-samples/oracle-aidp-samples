"""Compare wheel metadata with an explicit target rather than the planner host."""

import re
from dataclasses import dataclass, field
from pathlib import PurePosixPath
from typing import Optional

import yaml
from packaging.tags import compatible_tags, cpython_tags, parse_tag
from packaging.utils import canonicalize_name
from packaging.version import Version


def wheel_tags(value):
    component = r"[a-z0-9_]+(?:\.[a-z0-9_]+)*"
    if not isinstance(value, str) or not re.fullmatch(f"{component}-{component}-{component}", value):
        raise ValueError(f"Invalid wheel tag {value!r}.")
    if any(len(part.split(".")) > 32 for part in value.split("-")):
        raise ValueError("Too many components in a compressed wheel tag.")
    return parse_tag(value)


@dataclass
class Target:
    python: Version
    tags: set
    native_tags: Optional[list]
    pairs: set
    provided: dict
    environment: dict
    provided_jars: dict = field(default_factory=dict)

    @classmethod
    def load(cls, path):
        config = yaml.safe_load(path.read_text(encoding="utf-8")) if path else {}
        return cls.from_config(config)

    @classmethod
    def from_config(cls, config):
        if not isinstance(config, dict):
            raise ValueError("Expected a target profile mapping.")
        value = config.get("python_version", "3.11.0")
        if not isinstance(value, str) or not re.fullmatch(r"3\.\d{1,2}\.\d{1,4}", value):
            raise ValueError("Use a quoted CPython major.minor.patch for python_version.")
        version = Version(value)
        minor = version.release[:2]
        interpreter = f"cp{minor[0]}{minor[1]}"
        portable = set(compatible_tags(minor, interpreter, platforms=["any"]))
        possible = set(cpython_tags(minor, [interpreter], ["linux"])) | portable
        pairs = {(tag.interpreter, tag.abi) for tag in possible}
        explicit_tags = config.get("supported_tags")
        if explicit_tags is not None and not isinstance(explicit_tags, list):
            raise ValueError("supported_tags must be a list of wheel tags.")
        tags = portable.copy()
        for item in explicit_tags or []:
            for tag in wheel_tags(item):
                if (tag.interpreter, tag.abi) not in pairs or not (
                    tag.platform == "any" or tag.platform.startswith(("linux_", "manylinux", "musllinux_"))
                ):
                    raise ValueError(f"Target tag {tag} disagrees with Linux CPython {version}.")
                tags.add(tag)
        provided = config.get("provided_packages", {})
        if not isinstance(provided, dict):
            raise ValueError("provided_packages must map distribution names to versions.")
        if any(not isinstance(name, str) or not isinstance(ver, str) for name, ver in provided.items()):
            raise ValueError("Use distribution names and quoted versions in provided_packages.")
        versions = {}
        for name, ver in provided.items():
            key = canonicalize_name(name)
            if key in versions and Version(versions[key]) != Version(ver):
                raise ValueError(f"Conflicting target-provided versions for {key}.")
            versions[key] = str(Version(ver))
        env = {"python_version": f"{minor[0]}.{minor[1]}", "python_full_version": value,
               "implementation_version": value, "implementation_name": "cpython",
               "platform_python_implementation": "CPython", "platform_system": "Linux",
               "sys_platform": "linux", "os_name": "posix"}
        for key in ("platform_machine", "platform_release", "platform_version"):
            if key in config:
                if not isinstance(config[key], str):
                    raise ValueError(f"{key} must be a string.")
                env[key] = config[key]
        if "platform_machine" in env:
            machine = env["platform_machine"].lower()
            env["platform_machine"] = {"amd64": "x86_64", "arm64": "aarch64"}.get(machine, machine)
        machines = {arch for arch in ("x86_64", "aarch64")
                    if any(tag.platform.endswith("_" + arch) for tag in tags)}
        if machines:
            if len(machines) > 1 or ("platform_machine" in env and env["platform_machine"] not in machines):
                raise ValueError("supported_tags and platform_machine must describe one target architecture.")
            env["platform_machine"] = next(iter(machines))
        jars = config.get("provided_jars", {})
        if not isinstance(jars, dict):
            raise ValueError("provided_jars must map archive members to reviewed cluster libraries.")
        for member, pin in jars.items():
            if (not isinstance(member, str) or not re.fullmatch(r"java/[A-Za-z0-9][A-Za-z0-9._+-]*\.jar", member)
                    or not isinstance(pin, dict)
                    or set(pin) != {"workspace_path", "sha256", "spark_version", "scala_binary", "class_name"}
                    or not all(isinstance(v, str) for v in pin.values())):
                raise ValueError("Invalid provided_jars member or JVM library pin.")
            path = pin["workspace_path"]
            if (not re.fullmatch(r"/Workspace/(?:[\w .+-]+/)*[\w.+-]+\.jar", path)
                    or any(p in (".", "..") for p in path.split("/"))
                    or PurePosixPath(path).name != PurePosixPath(member).name
                    or not re.fullmatch(r"[a-f0-9]{64}", pin["sha256"])
                    or not re.fullmatch(r"\d+\.\d+\.\d+", pin["spark_version"])
                    or not re.fullmatch(r"\d+\.\d+", pin["scala_binary"])
                    or not re.fullmatch(r"(?:[A-Za-z_]\w*\.)+[A-Za-z_][\w$]*", pin["class_name"])):
                raise ValueError(f"Invalid workspace path, digest, runtime or class for {member}.")
        return cls(version, tags, explicit_tags, pairs, versions, env, jars)

    def compatibility(self, tags, requires_python):
        if requires_python and not requires_python.contains(self.python, prereleases=True):
            return "needs_build", f"Requires Python {requires_python}. Supply a wheel for CPython {self.python}."
        if self.tags.intersection(tags):
            return None
        if self.native_tags is None and any(
            (tag.interpreter, tag.abi) in self.pairs and "linux" in tag.platform for tag in tags
        ):
            return "review", "Supply supported_tags common to the AIDP driver and workers to check this native wheel."
        return "needs_build", f"Wheel tags do not match the target. Supply a compatible CPython {self.python} wheel."

    def as_dict(self):
        return {"python_version": str(self.python), "supported_tags": self.native_tags,
                "provided_packages": self.provided, "marker_environment": self.environment,
                **({"provided_jars": self.provided_jars} if self.provided_jars else {})}
