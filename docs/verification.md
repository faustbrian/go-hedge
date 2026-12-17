# Verification

[Documentation index](README.md)

Ordinary development starts with `go test ./...` or a focused test selector.
Run `scripts/check.sh` from the repository root. It runs `go vet`, the tests
with race detection, the glippy lint in `.glippy.toml`, govulncheck and gosec,
with tool versions pinned in `tools/go.mod`. CI runs the same script, repeats
the deterministic selection and background-worker tests, runs the architecture,
public API baseline, clean-consumer, dependency, license and documentation
checks and a short fuzz smoke, scans for secrets with gitleaks and checks pull
requests for incompatible API changes. See
[CONTRIBUTING.md](../CONTRIBUTING.md). CI-only changes do not require a module
release.

Deterministic clock tests control hedge and deadline races. Concurrency tests
exercise shared budgets, cancellation, late publication, disposal, and cleanup
waiting. Green coverage alone is not proof. Mutation testing is optional and
local, not a PR prerequisite. See
[contributor verification](../CONTRIBUTING.md#verification) for focused 2s fuzzing
and selected API/composition requirements.

Named deterministic-scheduling and fault-path gates repeat timing-independent
selection tests and exercise bounded factory, attempt, delay, cleanup, and
observer failures. The clean-consumer gate compiles and executes the public API
from a fresh module with workspace mode disabled. Supply-chain checks verify
module checksums, read-only dependency resolution, license disclosure, and the
absence of committed secrets.
