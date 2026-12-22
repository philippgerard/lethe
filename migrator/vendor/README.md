# Migrator compression dependency patches

These are the published crates.io sources for arrow-ipc 58.4.0 and
lance-encoding 6.0.0, including their upstream licenses. Lance encoding's license is copied from
the repository root at archive commit `24d578702d5a1dd3cb0ee1e249b4eeacc1e3dc5c`.
Each normalized Cargo.toml changes its zstd dependency from 0.13 to 0.14.5.
Lance encoding also backports the corrupt-file bounds checks from upstream
pull requests 8138 and 8144. `src/data.rs`, `src/encodings/logical/primitive.rs`
and `src/encodings/physical/binary.rs` are the published 6.1.0 files; every other
source file is 6.0.0. The version stays 6.0.0 because lancedb 0.29 pins it exactly.
Cargo.lock and Cargo cache markers are omitted; the migrator owns resolution.

Both upstream releases require the affected zstd 0.13 / zstd-safe 7 stack.
Using zstd >=0.14.5, zstd-safe >=8.4.0 and zstd-sys >=2.2.0 (Zstandard 1.6.0)
addresses the published RustSec compression advisories and CVE-2026-124851 without upgrading the legacy storage readers.
No advisories are ignored and all three release lockfile audits remain required.

Remove the lance-encoding backport when lancedb moves to lance-encoding 6.1 or newer.
Remove these patches when compatible upstream releases adopt fixed Zstandard.
Validate with the migrator round-trip suite and upstream compression tests.

Upstream archive SHA-256:

- `arrow-ipc-58.4.0.crate`: `29a908a11fcfb3fb2f6730f4ac15e367bc644e419155e96238f68cf3adde572b`
- `lance-encoding-6.0.0.crate`: `b4386ea75123fe6194e166f0f1d375b6041d44507fe7b7c63ac0da493de78a2f`
- `lance-encoding-6.1.0.crate` (backported files): `036c319e819e8f203f0018aa3ba715668fbe43042f9c72d25d07c0f15975024e`
