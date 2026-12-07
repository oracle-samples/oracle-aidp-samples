"""Shared pip argument classification; no notebook scanning or installation.

The exporter needs complete requirements (pins, extras, markers and references).
The migrator needs names for discovery, version constraints for installation,
and explicit unresolved findings for unsupported dependency forms.
Both projections come from this parser so an option value cannot become a package
in just one of the two paths. Source/magic detection remains the caller's job.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import re
import shlex

from packaging.requirements import InvalidRequirement, Requirement
from packaging.utils import InvalidWheelFilename, canonicalize_name, parse_wheel_filename


PIP_VALUE_FLAGS = frozenset({
    "-r", "--requirement", "-e", "--editable", "-c", "--constraint",
    "-f", "--find-links", "-i", "--index-url", "--pypi-url", "--extra-index-url",
    "-t", "--target", "--prefix", "--root", "--no-binary", "--only-binary",
    "-b", "--build", "-d", "--dest", "--src", "--source", "--source-dir",
    "--source-directory", "--log", "--log-file", "--local-log", "--cache-dir",
    "--proxy", "--timeout", "--default-timeout", "--retries",
    "--build-option", "--exclude", "--path", "--python-version", "--platform",
    "--abi", "--implementation", "--upgrade-strategy", "--progress-bar",
    "--exists-action", "--trusted-host", "--client-cert", "--cert",
    "--global-option", "--install-option", "--config-settings", "-C",
    "--report", "--python",
    "--root-user-action", "--use-deprecated", "--use-feature",
    "--keyring-provider", "--resume-retries",
    "--hash", "--group",
})
_SHORT_VALUE_FLAGS = frozenset({"-r", "-e", "-c", "-f", "-i", "-t", "-b", "-d", "-C"})
# pip install's no-value short options (for clustered-short expansion: in
# `-Ui<url>` the -U is upgrade and -i takes the rest as its value).
_SHORT_NOVALUE = frozenset("qvUIh")
# Long options pip install accepts WITHOUT a value — needed (together with the
# long members of PIP_VALUE_FLAGS) to resolve optparse-style unambiguous
# abbreviations the way pip itself does (`--extra-index` == `--extra-index-url`).
_NOVALUE_LONG_FLAGS = frozenset({
    "--no-index", "--require-hashes", "--upgrade", "--user", "--pre",
    "--quiet", "--verbose", "--no-deps", "--no-dependencies",
    "--no-cache-dir", "--force-reinstall", "--ignore-installed",
    "--no-build-isolation", "--check-build-dependencies", "--use-pep517",
    "--no-use-pep517", "--no-clean", "--prefer-binary", "--require-virtualenv",
    "--require-venv", "--no-input", "--isolated", "--break-system-packages",
    "--no-warn-script-location", "--no-warn-conflicts", "--compile",
    "--no-compile", "--ignore-requires-python", "--no-color",
})
_INDIRECT_FLAGS = frozenset({"-r", "--requirement", "-e", "--editable", "-c", "--constraint"})
# Flags that redirect WHERE pip resolves the listed names. A bare name from
# such a command must never be projected for installation from the default
# index: the customer's `--index-url https://pkgs.corp/simple acme-utils`
# would otherwise install whatever `acme-utils` is on public PyPI
# (dependency confusion). `--pypi-url` is pip's own alias of `--index-url`
# (pip _internal/cli/cmdoptions.py: index_url); `--no-index` (no value) means
# "ignore package indexes entirely", so its names are equally non-projectable.
_INDEX_FLAGS = frozenset({"-i", "--index-url", "--pypi-url", "--extra-index-url",
                          "-f", "--find-links"})
_NONNAME_PREFIXES = ("git+", "hg+", "svn+", "bzr+", "http://", "https://", "file://")
_NONNAME_SUFFIXES = (".txt", ".whl", ".tar.gz", ".zip")
_DIRECT_REFERENCE_RE = re.compile(
    r'^[A-Za-z0-9][A-Za-z0-9._-]*\s*(?:\[[^\]]*\]\s*)?@\s*')
_REDIRECT_RE = re.compile(r'\d*(?:>>|>\||>&|>|&>>|&>|<<<|<<|<&|<>|<)')


class _ShellBoundary(str):
    """An unquoted shell operator, never an option value or requirement."""


@dataclass(frozen=True)
class PipDependency:
    spec: str
    name: str | None = None
    name_only_reason: str = ""


@dataclass
class ParsedPipArguments:
    dependencies: list[PipDependency] = field(default_factory=list)
    unresolved: list[str] = field(default_factory=list)
    notices: list[str] = field(default_factory=list)
    # Hash-protected requests (--hash / --require-hashes) cannot be projected
    # to plain names/specs without weakening the requested integrity checks.
    # Keep parsed metadata, but expose no installable deps to either consumer.
    installation_blocked: bool = False
    # True when the command contains a provider form whose dependencies cannot
    # be safely projected to the audit/install requirements set.
    inference_barrier: bool = False

    @property
    def requirements(self) -> list[str]:
        if self.installation_blocked:
            return []
        return [dependency.spec for dependency in self.dependencies]

    @property
    def names(self) -> list[str]:
        if self.installation_blocked:
            return []
        return [dependency.name for dependency in self.dependencies if dependency.name]

    @property
    def managed_names(self) -> list[str]:
        """Provider identities that will be installed in the target context."""
        if self.installation_blocked:
            return []
        return [dependency.name for dependency in self.dependencies if dependency.name]

    @property
    def name_only_findings(self) -> list[str]:
        # Findings are operator/model-facing: redact credentials embedded in
        # reference URLs (git+https://token@host/...). The installable spec
        # itself stays verbatim in `dependencies`/`requirements`.
        return self.unresolved + [
            f"{_redact_userinfo(dependency.spec)} — {dependency.name_only_reason}"
            for dependency in self.dependencies if dependency.name_only_reason
        ]


def _normalise_tokens(tokens: list[str]) -> list[str]:
    out = []
    for token in tokens:
        if token.startswith("--") and "=" in token:
            key, _, value = token.partition("=")
            out.extend((key, value))
        elif (len(token) > 1 and token.startswith("-")
              and not token.startswith("--")):
            # Expand clustered short options (`-Ui<url>` → -U -i <url>): walk
            # known no-value shorts until a value-taking short, whose value is
            # the rest of the token. An unknown letter keeps the token as-is
            # (the parse loop's unknown-option path handles it).
            rest, expanded, known = token[1:], [], True
            while rest:
                flag = "-" + rest[0]
                if flag in _SHORT_VALUE_FLAGS:
                    expanded.append(flag)
                    if len(rest) > 1:
                        expanded.append(rest[1:])
                    rest = ""
                elif rest[0] in _SHORT_NOVALUE:
                    expanded.append(flag)
                    rest = rest[1:]
                else:
                    known = False
                    break
            out.extend(expanded if known and expanded else (token,))
        else:
            out.append(token)
    return out


_KNOWN_LONG_FLAGS = (frozenset(f for f in PIP_VALUE_FLAGS if f.startswith("--"))
                     | _NOVALUE_LONG_FLAGS | {"--hash", "--group"})


def _redact_userinfo(value: str) -> str:
    """Private index URLs often embed `user:token@`; never echo it in findings.

    Greedy up to the LAST `@` before the first `/` — URL parsers (and pip)
    split userinfo at the last `@`, so a password containing `@` would
    otherwise stay partially visible."""
    return re.sub(r"://[^/\s]+@", "://<redacted>@", value)


def _artifact_distribution_name(spec: str) -> str | None:
    """Derive an artifact distribution only when its filename proves one."""
    basename = (
        spec.split("?", 1)[0].split("#", 1)[0].replace("\\", "/")
        .rsplit("/", 1)[-1]
    )
    if basename.lower().endswith(".whl"):
        try:
            name, _, _, _ = parse_wheel_filename(basename)
        except InvalidWheelFilename:
            return None
        return canonicalize_name(str(name))
    for suffix in (".tar.gz", ".zip", ".egg"):
        if basename.lower().endswith(suffix):
            stem = basename[:-len(suffix)]
            match = re.match(r"^(.+?)-(?=\d)", stem)
            return canonicalize_name(match.group(1)) if match else None
    return None


def _classify(spec: str, result: ParsedPipArguments, *, legacy_dynamic_versions: bool = False) -> None:
    if not spec:
        return
    # Migration-only compatibility with pre-PR105 package-name installation.
    # Do not evaluate notebook expressions or weaken export/hash validation.
    if legacy_dynamic_versions:
        dynamic = re.fullmatch(
            r"([A-Za-z0-9](?:[A-Za-z0-9._-]*[A-Za-z0-9])?)==\{[A-Za-z_][A-Za-z0-9_]*\}", spec)
        if dynamic and dynamic[1].lower() != "pip":
            name = dynamic[1]
            result.dependencies.append(PipDependency(name, name))
            result.notices.append(
                f"{spec}: using package-only requirement '{name}' (pre-PR105 behavior); "
                "dynamic version is not enforced")
            return
    if "{" in spec or "}" in spec:
        result.unresolved.append(f"{spec} — contains an unresolved interpolation")
        result.inference_barrier = True
        return
    # Preserve URL/archive requirements for the exporter, without EVER exposing
    # a guessed name to the migrator. This preserves the exporter's existing
    # ability to carry pip-specific requirements through consolidation.
    direct = _DIRECT_REFERENCE_RE.match(spec)
    if direct is None and (spec.lower().startswith(_NONNAME_PREFIXES)
                           or spec.lower().endswith(_NONNAME_SUFFIXES)):
        name = _artifact_distribution_name(spec)
        result.dependencies.append(PipDependency(
            spec, name, name_only_reason="not installable by name"))
        if name is None:
            result.inference_barrier = True
        return
    if spec.startswith(("/", "./", "../")):
        name = _artifact_distribution_name(spec)
        result.dependencies.append(PipDependency(
            spec, name, name_only_reason="not a valid package name (local path)"))
        if name is None:
            result.inference_barrier = True
        return
    try:
        requirement = Requirement(spec)
    except InvalidRequirement:
        name = _artifact_distribution_name(spec)
        if name is not None:
            result.dependencies.append(PipDependency(
                spec, name, name_only_reason="not installable by name"))
            return
        reason = ("direct reference is incomplete or invalid" if direct
                  else "not a valid package name or requirement")
        result.unresolved.append(f"{spec} — {reason}")
        result.inference_barrier = True
        return
    if requirement.url is not None:
        result.dependencies.append(PipDependency(
            spec, name_only_reason="direct reference not installable by name"))
    elif requirement.name.lower() != "pip":
        result.dependencies.append(PipDependency(spec, requirement.name))


def parse_pip_tokens(tokens: list[str], *, legacy_dynamic_versions: bool = False) -> ParsedPipArguments:
    """Classify arguments after 'install'; argv callers must not be re-split.

    Shell callers supply explicit boundary tokens; literal argv strings such
    as ";" are data, not shell syntax. No expressions are evaluated.
    """
    result = ParsedPipArguments()
    tokens = _normalise_tokens(tokens)
    hash_blocked = False
    i = 0
    while i < len(tokens):
        token = tokens[i]
        if isinstance(token, _ShellBoundary):
            break
        if token.startswith("-"):
            if token.startswith("--") and token not in _KNOWN_LONG_FLAGS and len(token) > 2:
                # pip's optparse accepts unambiguous long-option abbreviations
                # (`--extra-index` == `--extra-index-url`). Resolve them the
                # same way so an abbreviated index option cannot slip past the
                # dependency-confusion guard; an ambiguous abbreviation that
                # could be an index option fails closed.
                matches = [f for f in _KNOWN_LONG_FLAGS if f.startswith(token)]
                if len(matches) == 1:
                    token = matches[0]
                elif len(matches) > 1:
                    result.inference_barrier = True
                    # pip rejects an ambiguous abbreviation outright, so no
                    # package from this command would install — mirror that.
                    result.installation_blocked = True
                    result.unresolved.append(
                        f"{token} — ambiguous option abbreviation "
                        f"({', '.join(sorted(matches))}); arguments need manual review")
                    i += 1
                    continue
            if token == "--hash":
                result.installation_blocked = True
                hash_blocked = True
                result.unresolved.append(
                    "--hash — per-requirement hash option is unsupported in an install command; "
                    "use a hashed requirements file; unhashed installation not attempted")
            elif token == "--require-hashes":
                # A no-value flag: do not consume the next package. Retain
                # metadata, but never silently strip an integrity requirement.
                result.installation_blocked = True
                hash_blocked = True
                result.unresolved.append(
                    "--require-hashes — hash verification cannot be preserved by this command "
                    "conversion; unhashed installation not attempted")
            if token in PIP_VALUE_FLAGS and (
                    i + 1 == len(tokens) or isinstance(tokens[i + 1], _ShellBoundary)
                    or (token in ("--hash", "--group")
                        and (not tokens[i + 1] or tokens[i + 1].startswith('-')))):
                if token in _INDIRECT_FLAGS or token == "--group":
                    result.inference_barrier = True
                if token in _INDEX_FLAGS:
                    # A truncated index option still declared a custom source;
                    # fail closed rather than install the names from the
                    # default index.
                    result.installation_blocked = True
                    result.inference_barrier = True
                result.unresolved.append(f"{token} — missing option value")
                i += 1  # Leave the boundary to terminate the command.
            elif token == "--group":
                result.inference_barrier = True
                result.unresolved.append(
                    f"--group {tokens[i + 1]} — dependencies are declared in pyproject.toml; "
                    "dependency group not resolved")
                i += 2
            elif token in ("-e", "--editable"):
                result.inference_barrier = True
                value = tokens[i + 1] if i + 1 < len(tokens) else "?"
                # Preserve the customer's editable source for the exporter's
                # requirements transaction. The name-only migrator projection
                # still receives no guessed package name and reports why.
                result.dependencies.append(PipDependency(
                    f"{token} {value}",
                    name_only_reason="editable source not installable by name",
                ))
                i += 2
            elif token in _INDIRECT_FLAGS:
                result.inference_barrier = True
                # A requirements/constraints file can carry index options
                # (--index-url/--no-index/...) for the WHOLE command, so bare
                # names alongside -r/-c must not be resolved against the
                # default index either (same dependency-confusion class).
                result.installation_blocked = True
                value = tokens[i + 1] if i + 1 < len(tokens) else "?"
                result.unresolved.append(
                    f"{token} {_redact_userinfo(value)} — dependencies are declared "
                    "elsewhere; any packages listed alongside are not installed "
                    "automatically")
                i += 2
            elif token == "--no-index":
                # A no-value flag: "ignore package indexes entirely" — the
                # command's names resolve only from --find-links sources, so
                # projecting them onto the default index is the same
                # dependency-confusion path as a custom index. Fail closed.
                result.installation_blocked = True
                result.inference_barrier = True
                result.unresolved.append(
                    "--no-index — package indexes disabled for this command; "
                    "the listed packages are not resolvable against the "
                    "default index and are not installed automatically")
                i += 1
            elif token in _INDEX_FLAGS:
                # Dependency-confusion guard: never project this command's
                # names for installation from the default index (see
                # _INDEX_FLAGS). Reported, not silently dropped.
                result.installation_blocked = True
                result.inference_barrier = True
                value = tokens[i + 1] if i + 1 < len(tokens) else "?"
                result.unresolved.append(
                    f"{token} {_redact_userinfo(value)} — custom package "
                    "index/source; the listed packages are not resolvable "
                    "against the default index and are not installed "
                    "automatically; download them from that source and "
                    "install the files via the cluster libraries API")
                i += 2
            elif token in PIP_VALUE_FLAGS:
                i += 2
            else:
                i += 1
            continue
        # Group name/extras @ location before accepting any bare name. This
        # also handles quoted, attached and spaced-extras reference forms.
        reference, end = token, i + 1
        direct = _DIRECT_REFERENCE_RE.match(reference)
        while direct is None and end < len(tokens) and (
                tokens[end].startswith("@")
                or (tokens[end].startswith("[") and "[" not in reference)
                or ("[" in reference and "]" not in reference)):
            reference += " " + tokens[end]
            end += 1
            direct = _DIRECT_REFERENCE_RE.match(reference)
        if direct is not None:
            if not reference[direct.end():].strip() and end < len(tokens):
                location = tokens[end]
                if location and not location.startswith(("-", "#", ";", "&", "|")):
                    reference += " " + location
                    end += 1
            _classify(reference, result, legacy_dynamic_versions=legacy_dynamic_versions)
            i = end
        else:
            _classify(token, result, legacy_dynamic_versions=legacy_dynamic_versions)
            i += 1
    # A hash-protected direct artifact whose distribution identity cannot be
    # parsed must remain an explicit unresolved barrier.  Otherwise a later
    # import audit could infer an unhashed package with the same import name,
    # defeating the integrity requirement even though this install was
    # correctly suppressed.
    if hash_blocked and any(
        dependency.name is None for dependency in result.dependencies
    ):
        result.inference_barrier = True
        marker = (
            "hash-protected dependency has no parseable distribution identity; "
            "inference suppressed"
        )
        if marker not in result.unresolved:
            result.unresolved.append(marker)
    return result


def _shell_word_end(text: str, start: int, *, redirect_target: bool = False) -> int:
    """Locate a word without losing its quote/escape boundaries.

    Leave version operators inside ordinary words (``pydantic<2``). Only a
    redirection operand stops at another unquoted redirection operator.
    shlex, not this boundary scanner, decodes the resulting word.
    """
    i, quote = start, None
    while i < len(text):
        char = text[i]
        if char == "\\" and quote != "'":
            i += 2
            continue
        if quote:
            if char == quote:
                quote = None
        elif char in "\"'":
            quote = char
        elif char.isspace() or char in ";&|" or (redirect_target and char in "<>"):
            break
        i += 1
    return min(i, len(text))


def _shell_arguments(text: str) -> tuple[list[str], list[str], list[str]]:
    """Separate output redirects before quote removal; never execute a shell."""
    tokens, notices, findings = [], [], []
    i = 0
    while i < len(text):
        if text[i].isspace():
            i += 1
            continue
        if text[i] == "#":
            break
        redirect = _REDIRECT_RE.match(text, i)
        if redirect:
            start, operator = i, redirect.group()
            i = redirect.end()
            while i < len(text) and text[i].isspace():
                i += 1
            end = _shell_word_end(text, i, redirect_target=True)
            if end == i or text[i:i + 1] == "#":
                findings.append(f"{operator} — missing redirection target")
                continue
            raw_target = text[i:end]
            i = end
            try:
                target = shlex.split(raw_target)  # Never open the path.
            except ValueError:
                findings.append(f"{text[start:end]} — invalid redirection target")
                continue
            if not target or not target[0]:
                findings.append(f"{operator} — missing redirection target")
                continue
            if "<" in operator:
                findings.append(f"{text[start:end]} — input redirection is unsupported")
            else:
                notices.append(
                    f"shell redirection {text[start:end]!r} not reproduced "
                    "by cluster-library installation")
            continue
        if text[i] in ";&|":
            # Retain the boundary for missing-option-value detection, but do
            # not parse a later shell command (or its quotes) as dependencies.
            tokens.append(_ShellBoundary(text[i]))
            break
        end = _shell_word_end(text, i)
        raw = text[i:end]
        try:
            tokens.extend(shlex.split(raw))
        except ValueError:
            findings.append("unbalanced shell quotes — arguments need manual review")
            tokens.extend(raw.split())  # Existing best-effort fallback, now loud.
        i = end
    return tokens, notices, findings


def parse_pip_arguments(args_text: str, *, legacy_dynamic_versions: bool = False) -> ParsedPipArguments:
    """Parse shell-style pip arguments, retaining complete requirement specs."""
    text = (args_text or "").strip()
    findings = []
    continued = False
    if text.endswith("\\"):
        continued = True
        findings.append(
            "line continuation (`\\`) — command spans multiple lines; the "
            "unseen remainder may name a custom index, so nothing from this "
            "command is installed automatically")
        text = text.rstrip("\\").strip()
    tokens, notices, shell_findings = _shell_arguments(text)
    result = parse_pip_tokens(tokens, legacy_dynamic_versions=legacy_dynamic_versions)
    result.unresolved[:0] = findings
    result.unresolved.extend(shell_findings)
    if findings or shell_findings:
        # An incomplete shell parse may hide an arbitrary provider.  Keep the
        # barrier structured so every caller suppresses inference consistently.
        result.inference_barrier = True
    if continued:
        # The continuation's unseen remainder can carry --index-url/-f etc.
        # (dependency confusion): fail closed — the seen names must not be
        # projected for default-index installation either.
        result.installation_blocked = True
    result.notices.extend(notices)
    return result
