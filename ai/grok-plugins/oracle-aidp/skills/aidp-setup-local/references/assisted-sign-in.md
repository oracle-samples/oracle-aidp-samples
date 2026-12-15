# Assisted sign-in

Read this when the user asks for help with OCI authentication, or when an expired security-token session needs a refresh. Follow it before any sign-in or AIDP request in that flow.

## Agent helps with authentication

Only enter this flow after the user explicitly asks for help. Select `security_token` with the `AIDPCLI` profile without asking. `AIDPCLI` is the profile this plugin signs in to for its own use, so assisted sign-in never replaces a profile the user set up, such as `DEFAULT`, which other OCI tools may share. A profile the user explicitly provided, or a remembered `lastUsedAuth` selection, stays in use; `AIDPCLI` applies only when the plugin chooses the profile. Never ask the user which authentication method or which OCI profile to use, and never present the available profiles for them to pick from, even when several exist or some have expired tokens. Use a different method or profile only when the user explicitly provides one; the only exception is the question in "Never sign in over another profile type" below.

When the plugin selected the profile itself, because the user provided no profile or authentication mode and no `lastUsedAuth` is remembered, authenticate before any AIDP request, including a read-only one; never try the workspace list or the pending request first. Immediately before sign-in, choose `<config_file>` as in step 3 of the security-token steps below, run the profile-type check in "Never sign in over another profile type" for `AIDPCLI`, and when it allows sign-in, run one local check of the profile against that config; `--local` reads only the token's expiry time and needs no network:

```bash
env OCI_CLI_CONFIG_FILE="<config_file>" \
  oci session validate --profile AIDPCLI --auth security_token --local
```

- `Session is valid until <time>`: the profile already has a working session; skip browser sign-in and continue to workspace-list validation.
- Any other result, such as `Profile 'AIDPCLI' not found` or `Session has expired`: continue to the security-token steps below; the request for help already authorized sign-in.

After sign-in, run the workspace-list validation. A `401 NotAuthenticated` from it follows the authentication checkpoint.

When the user named the profile while asking for help, use it directly for a read-only request's workspace-list validation. If that fails because the profile is not in the OCI config (`Profile '<profile_name>' not found in config file`, which the CLI may print as a `ProfileNotFound` traceback), continue to the security-token steps; if it fails with the `security_token_file` error, follow "Never sign in over another profile type".

For a mutation or standalone authentication setup, run profile reuse validation instead of the local check before starting browser authentication. When it is valid, show its tenancy name and ask whether to continue, or omit unavailable details and ask whether to continue with the active profile. If the profile is missing, invalid, expired, or confirmed active in a different region, explain the result and continue to the security-token authentication steps because the user's request for assisted authentication already authorized that flow.

## Never sign in over another profile type

`oci session authenticate` deletes any existing profile with the same name and writes a new one without asking, so signing in over an API-key profile would remove its key settings for every tool that uses it.

Immediately before every `oci session authenticate`, including a refresh after `401 NotAuthenticated` and each separate-profile candidate below, check the profile's sign-in method with this read-only command, using the same `OCI_CLI_CONFIG_FILE` as the sign-in. It reads key names only, never values, and needs no network. Resolve `../scripts/oci_profile_type.py` relative to this reference's directory:

```bash
env OCI_CLI_CONFIG_FILE="<config_file>" \
  python3 <skill_directory>/scripts/oci_profile_type.py --profile <profile_name>
```

- `"profileType": "missing"` or `"security_token"`: sign-in may proceed.
- `"profileType": "api_key"` or `"other"`: the profile is set up for another method.
- `"profileType": "unreadable"`: the OCI config could not be read. When a sandbox may be blocking access to it, rerun the same check once with the approval the environment requires; never sign in before the check reports another result. Otherwise stop and report it; do not sign in.

Also treat a profile as set up for another method when the profile-validation helper returns `not_security_token_profile`, or when an AIDP command using `--auth security_token` fails with `security_token auth requires security_token_file in the OCI config profile.` Never start or continue security-token sign-in for that profile, even in the assisted flow. Ask exactly:

```text
OCI profile <profile_name> is set up for a different sign-in method, such as an API key, so I won't replace it with a security-token sign-in. Would you like me to use it with API-key authentication, or sign in to a separate AIDPCLI profile instead?
```

When `<profile_name>` is `AIDPCLI`, its last option is `or sign in to a separate AIDPCLI1 profile instead?`. If the user chooses API-key authentication, retain that profile with `api_key` and retry the failed request once. If they choose a separate profile, run the profile-type check above for it. If it reports `api_key` or `other`, preserve that profile and try `AIDPCLI1`, then `AIDPCLI2`, and so on, applying the same check to each candidate; do not ask the user for another name, and name the profile actually used in security-token step 1's message. For a candidate reported `missing`, continue to sign-in. For one reported `security_token`, run `oci session validate --profile <new_profile_name> --auth security_token --local` against the same scoped OCI config: if valid, reuse it; otherwise continue to sign-in for that profile. For `unreadable` or any other error, stop and report it before sign-in. Signing in again is safe only for a profile the check reports as `security_token`, such as one whose token expired, because its own settings are all rewritten by sign-in.

## Security token

1. Use the resolved region from the AIDP instance OCID; do not request the region again. Tell the user:

   ```text
   I’ll use OCI security-token authentication with the <profile_name> profile and region <resolved_region> from the AIDP instance OCID.

   I will run:
   oci session authenticate --region <resolved_region> --profile-name <profile_name>
   ```

   OCI sign-in lets the user select their tenancy in the browser, so do not ask for a tenancy name.
2. Use `AIDPCLI` as the OCI profile name unless the user explicitly provided another profile or a remembered selection supplies one. Never run this command for a profile covered by "Never sign in over another profile type" above, and never run it before that section's profile-type check has allowed sign-in for this profile in this attempt.
3. Select the OCI config and token locations:
   - If `OCI_CLI_CONFIG_FILE` is set, use it as `<config_file>` and use a `sessions` directory beside it as `<token_directory>`.
   - Otherwise use the normal OCI config and session locations.
4. Start browser-based authentication:
   - Explain that authentication opens a browser or prints a login link.
   - Check whether TCP port `8181` is already in use. If the authentication process started by this flow owns it, keep that process running and continue reading its terminal output; do not start a second authentication attempt. Never terminate an unrelated process without user approval.
   - Ensure the parent directories for `<config_file>` and `<token_directory>` exist. Do not create an empty config file before authentication.
   - Run the following command in a foreground pseudo-terminal that provides a persistent session handle. Keep polling that same session while it waits for the browser callback; do not replace it with another process because output is temporarily idle.

   ```bash
     env OCI_CLI_CONFIG_FILE="<config_file>" oci session authenticate \
     --region <resolved_region> \
     --profile-name <profile_name> \
     --config-location <config_file> \
     --token-location <token_directory>
   ```

   Never add `--no-browser` in this assisted security-token flow. In a fresh environment it requires another authentication method, can invoke API-key bootstrap, and can produce a misleading missing-user-OCID error.
5. Watch the running process. When it prints `You can also open the following URL in a web browser window to continue:`, immediately send the complete clickable URL while keeping the process alive. If an attempt is restarted, clearly identify the new URL as the only one to use.
   - Keep the active task and the same pseudo-terminal session open while authentication waits for the browser callback. Do not finish the response or release the authentication process merely because its output is temporarily idle. If the user must act after an interruption or a progress message may no longer be visible, repeat the complete URL for the currently running attempt. Never repeat or recommend a URL from an earlier attempt.
6. Ask the user to complete sign-in and MFA. Browser success alone is not CLI completion: continue polling the same process until it exits successfully and prints `Config written to: <config_file>`. Then read the new session's expiry with one local check against the same config; `--local` reads only the token's expiry time and needs no network:

   ```bash
   env OCI_CLI_CONFIG_FILE="<config_file>" \
     oci session validate --profile <profile_name> --auth security_token --local
   ```

   It prints `Session is valid until <time>` in the machine's local time. Tell the user as a one-line FYI, after a new sign-in and after a refresh alike, for example `FYI: your OCI session for profile <profile_name> is valid until <time> (local time).` Put it in the final message of that turn, after the result, because progress updates may be collapsed; show it only there. It is information only: do not ask about it, list it as a next step, or repeat it. Report the time exactly as printed and never estimate the session length. Do not open or decode the token yourself. If this check fails, handle it as uncertain completion in step 7.
7. If the browser reports success but the process exits early, its output is lost, or completion is otherwise uncertain, do not request another login yet. First run this bounded local check against the same config:

   ```bash
   env OCI_CLI_CONFIG_FILE="<config_file>" \
     oci session validate --profile <profile_name> --auth security_token
   ```

   - If valid, tell the user the expiry from its `Session is valid until` line in the same one-line form as step 6, retain the profile, and continue to AIDP validation without another login.
   - If invalid and the original process is still running, keep polling it. Ask before stopping that exact process if it is genuinely stuck.
   - If invalid after the process has exited, report its final error or exit status, verify port `8181` is free, and restart the same browser command at most once. Relay its fresh URL and tell the user not to reuse an older link.
8. Only after that retry also fails may the user be asked to run authentication locally. Provide the exact command above, including the selected config and token paths. After the user says it completed, run the same `oci session validate` check before any AIDP request, and report its expiry in the same one-line form as step 6.
9. Proceed to the AIDP workspace-list command after confirmed CLI success or successful session validation. Otherwise stop with the actual authentication error. Do not switch to `--no-browser` or API-key authentication.
