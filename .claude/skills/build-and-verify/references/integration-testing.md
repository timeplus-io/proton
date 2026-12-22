# Integration Testing Reference

Integration suites live under `tests/integration/<suite>/` and are driven by
`pytest`. They typically start additional services (object storage, catalogs,
other databases, or Proton itself) and may use a shared Docker Compose
environment.

## Run an existing suite

1. Read the suite's `README.md` first (`tests/integration/<suite>/README.md`).
   It defines:
   - required host dependencies (Python packages, Java, Docker);
   - how to start/stop/reset the environment;
   - required environment variables and ports;
   - exact pytest commands for the whole suite, one file, or one test;
   - expected pass/fail/skip status before and after a fix.
2. Follow that README rather than guessing commands. Suites may use different
   Compose files, env toggles, fixtures, or service-host mappings.
3. Common local pattern for a Docker Compose-backed suite:

   ```bash
   cd tests/integration/<suite>
   docker compose up -d          # start dependency services
   docker compose ps             # confirm services are ready
   ./<suite-start-script>        # if the suite uses a local compiled Proton binary
   cd ..
   <suite-specific env vars> pytest -s --timeout=900 <suite-path>
   ```

4. Keep a shared Compose environment and local server running across targeted
   pytest runs to avoid repeated startup time; reset them only when state must
   be clean.
5. Stop/reset the environment when done, following the suite README (commonly
   a local stop script and `docker compose down -v` from the suite directory).

## Verify against the worktree, not a prebuilt artifact

The artifact under test must contain the current worktree's changes.

- For local integration runs, prefer the compiled binary from the current
  worktree (`build/programs/stripped/bin/proton`, falling back to
  `build/programs/proton`) when the suite supports running a local server
  binary. Follow the suite README/start script to launch it and point the
  tests at it.
- If a suite instead runs services from container images or a mounted
  prebuilt binary, check its README for the image/binary override and
  recreate the service after rebuilding.
- Rebuild and restart the local server after changing C++ code; a running
  daemon keeps the old binary loaded.
- Run the suite from the worktree it belongs to; do not reuse build artifacts
  or running servers from another checkout.
- Only treat results as fix evidence when the artifact under test clearly
  contains the diff. Otherwise classify the result as `infra-or-environment`
  and do not claim the fix passed.

## Reading results

- Newly added regression tests may intentionally fail before the fix. Verify
  that the failure matches the reported bug and not an environment/setup error.
- Baseline/positive tests, legacy skips, and runtime-dependent skips are
  documented in the suite README; distinguish expected failures/skips from real
  regressions.
- Prefer targeted suite/test runs during iteration, then widen to the related
  suite or baselines after the fix.

## Adding a new integration test or suite

- Put area-related integration tests together in an existing suite under
  `tests/integration/<suite>/`, or create a new suite directory when a new
  service/environment is required.
- Include `__init__.py`, `test*.py` modules, any `configs/`, a Compose file (if
  needed), and a `README.md` documenting prerequisites, environment startup,
  env vars/ports, commands, expected statuses, and cleanup.
- Prefer one shared Compose environment for related suites instead of multiple
  ad hoc environments.
- Keep fixtures deterministic and self-contained; assert on relative values or
  layout metadata rather than hard-coded IDs/sizes where possible.
- Ensure `pytest <suite-path>` collects all suite tests and supports selected
  files/tests via standard pytest paths and `-k`.