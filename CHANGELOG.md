# Changelog

## Unreleased

### Changed

- Run CI with this repository's own `scripts/check.sh` and standard tools
  pinned in `tools/go.mod`: `go vet`, race-enabled tests, glippy, govulncheck,
  gosec, gitleaks and apidiff, plus the repository's architecture, public API,
  clean-consumer, dependency and documentation checks and a fuzz smoke. The
  repository no longer depends on go-library-tools; `.golib.yaml`,
  `modules.json`, `packages.json`, the Makefiles, the cspell setup, the API
  text baseline and the `.verification` evidence are removed.
- Consume the published Resilience v2 shared budget while retaining the explicit
  v1 route and existing Hedge API. Reject contexts carrying both scope versions
  before factory invocation or charging either budget, preserve borrowed
  physical-attempt ownership and lineage, and classify v2 admission errors
  directly without legacy error traversal.

- Register the released public API baseline with the shared compatibility gate while retaining the repository-owned API snapshot oracle.

- Adopt the checksum-verified `go-library-tools` v1.4.0 CLI, schema-v2 cohesion
  metadata, repository-local `make cohesion` gate, and immutable W14-enforcement
  workflow, and reconcile the `go-resilience` checksum to its published v1.0.0
  archive without changing the hedge API or runtime behavior.

- Replace the repository-local verification implementation with the pinned
  `go-library-tools` v1.0.14 CLI and reusable workflow while preserving package
  policy and content-addressed verification evidence.
- Make architecture verification portable to CI runners without `ripgrep` and
  restrict it to repository-owned Go sources.

### Documentation

- Clarify published-result selection, partial-value ownership, cooperative
  cleanup and callback deadlines, shared permit ownership, metadata privacy,
  and scheduling-slot delays in source/API documentation and the native API
  snapshot, without changing execution behavior.

- Clarify root and independently releasable nested-module tag conventions,
  route adoption discussions and vulnerability reports to their dedicated
  GitHub facilities, and correct the v1.0.0 date to the signed tag and
  published release chronology.

- Add canonical v1 installation, stable Go support, lifecycle and ownership,
  project support, and security-reporting guidance.

- Publish the module's family, selection, ownership, lifecycle, support, and
  delivery metadata, and link the README to the immutable v1.4.0 ecosystem
  index and family guidance.

- Replace the archived monorepo link with package-owned documentation.

## 1.2.0 - 2026-10-22

### Changed

- Publish the current source and documentation with a fresh immutable tag.
- Build with Go 1.27.3 to address GO-2026-6809 in `crypto/x509`.
  Consumers should use Go 1.27.3 or newer.

## 1.1.1 - 2026-10-06

### Changed

- Update the retained Resilience v1 budget dependency to v1.1.0 and align
  its MIT license disclosure. Preserve explicit v1/v2 scope selection,
  borrowed permit ownership, the Hedge API, and the existing Go 1.27 minimum.

- Update the benchmark-only Failsafe-Go comparator to v0.9.8 without changing
  the Hedge API or budget composition. Applications also importing Failsafe
  can select this newer version through the shared module graph; explicit
  implementations of its bulkhead or circuit-breaker builder interfaces may
  need the newly added methods. Reconcile comparator and production Resilience
  license disclosures with the adopted versions.

## 1.0.3 - 2026-10-01

### Changed

- Keep reusable CI and its checked-out tooling on the same v1.8.4 source
  while retaining the checksum-verified v1.4.0 CLI bootstrap.

## 1.0.2 - 2026-09-30

### Fixed

- Stop the scheduled hedge timer when caller cancellation is observed through
  the total-deadline path, preserving the caller-cancellation cause and report.

### Security

- Document callback trust, aggregate admission and cleanup limits, privacy
  boundaries, residual-risk owners, and coordinated disclosure procedures.

## 1.0.0 - 2026-08-26

### Changed

- Exclude intentional nested modules from root local-proxy archives so local,
  bootstrap, CI, and public module checksums describe the same source
  boundary.

- Track the pinned documentation-tool lockfile so clean CI checkouts install
  the exact validated cspell dependency.

- Reconcile standalone dependency checksums against deterministic current
  module archives so CI, local verification, and release consumers resolve
  identical content.

- Harden standalone documentation validation with deterministic spelling and
  link checks, package-specific documentation gates, and repository-local
  contributor guidance.

### Changed

- Publish the module from its standalone `github.com/faustbrian/go-hedge` identity while preserving its documented API and behavior.

### Documentation

- Link the package README to package-owned documentation.

### Added

- Add opt-in consumption of the shared `resilience` budget with coordinated
  nested attempt lineage and bounded retry-plus-hedge amplification.
- Add an explicitly replay-safe, deadline-bounded hedged execution policy with
  fixed, scheduled, and dynamic delays.
- Add shared outstanding-work budgets, deterministic result selection,
  cooperative loser cancellation, explicit result disposal, cleanup waiting,
  and bounded lifecycle observations.
- Require budgets to declare a validated finite capacity and add pinned
  Failsafe-Go comparison benchmarks as a development-only dependency.
- Add explicit deterministic-scheduling, fault-path, clean-consumer, and
  supply-chain gates to the module contract.
- Replace the narrow mutation smoke check with the repository's complete viable
  mutant contract.

No migration is required because this is the first release.
