# Security Policy

## Upstream context

sled uses some unsafe functionality in the core lock-free algorithms, and in a few places to more efficiently copy data.

Reports for upstream sled can follow the [upstream security policy](https://github.com/spacejam/sled/blob/main/SECURITY.md). Use the private fork channel below for HydraCache builds.

If you are a bug hunter or a person with a security interest, here is my mental model of memory corruption risk in the sled codebase:

1. memory issues relating to the lock-free data structures in their colder failure paths. these have been tested a bit by injecting delays into random places, but this is still an area with elevated risk
1. anywhere the `unsafe` keyword is used

## Maintained version

`hydra-sled 0.34.7-hydra.1` is the planned HydraCache fork version. Security support applies to the current maintenance line.

## Private reporting

Use [GitHub private vulnerability reporting](https://github.com/javaquasar/sled/security/advisories/new). Include the affected fork and version. We aim to acknowledge the report within seven calendar days.

After confirmation, maintainers coordinate a fixed release, publish a GHSA, request a CVE where applicable, submit a RustSec advisory and yank affected releases as appropriate. Follow the [HydraCache advisory procedure](https://github.com/javaquasar/hydracache/blob/main/docs/SECURITY_ADVISORIES.md).

## Upstream tracking and retirement

This is a temporary fork. The [weekly upstream advisory check](https://github.com/javaquasar/hydracache/blob/main/.github/workflows/fork-upstream-advisories.yml) tracks its upstream package. Retire after an approved replacement storage engine preserves persistent data and rollback. See the [fork decisions](https://github.com/javaquasar/hydracache/blob/main/docs/security/fork-decisions.md).

