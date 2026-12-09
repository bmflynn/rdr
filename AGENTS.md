# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Overview

`rdr` creates and manipulates JPSS HDF5 Raw Data Records (RDRs) (S-NPP, JPSS-1 to JPSS-4). It turns spacepacket (Level-0) data into RDR HDF5 files, and dumps the packets in an RDR back to NASA EOSDIS style PDS files. The format reference is CDFCB-X Vol II (not publicly hosted; section numbers are cited in code comments).

## Commands

```
cargo build
cargo test                                  # all tests
cargo test -p rdr -- <test_name>            # one test in the library (use -p rdr-cmd for the CLI)
cargo clippy
./scripts/fetch_testdata.sh                 # download HDF5 fixtures into rdr-lib/tests/fixtures (needs network)
./scripts/dist.sh                           # release build + tarball in dist/ (needs jq, rsync)
```

- Building needs `libhdf5-dev` (CI installs it). `hdf5-sys` also has the `static` feature.
- `.cargo/config.toml` forces target `x86_64-unknown-linux-gnu` with a static CRT. Build output goes to `target/x86_64-unknown-linux-gnu/`, not `target/debug/`.
- Test fixtures are fetched, not committed (`*.h5` and `*.dat` are git-ignored). Some unit tests in `rdr-lib/src/rdr.rs` read `rdr-lib/tests/fixtures`, so run the fetch script first. CI also uses git LFS.
- Run the CLI with `cargo run -- <subcommand>`, for example `cargo run -- create --help`.

## Workspace layout

Two crates in a Cargo workspace. Note the package and binary names:

- `rdr-lib/` is the library, package name **`rdr`** (`use rdr::...`).
- `rdr-cmd/` is the CLI, package name **`rdr-cmd`**, producing a binary named **`rdr`**. One `command_*.rs` file per subcommand, wired up in `main.rs`. `command_deaggr.rs` is an empty stub (`deagg` is not implemented).

Both crates have a `build.rs` that embeds build metadata. `rdr-cmd/build.rs` sets `GIT_SHA` and `H5_VERSION` (it shells out to `git`). `rdr-lib/build.rs` copies `etc/*.config.yaml` into `OUT_DIR` so `config.rs` can `include_str!` them.

## Architecture

Creation pipeline (`rdr create`, see `rdr-cmd/src/command_create.rs`):

1. `jpss_merge` (`merge.rs`) merges the input spacepacket files, sorted by time and APID. It uses a fixed APID order of `[826, 821]` because VIIRS needs it. This uses the external `ccsds` crate (a git dependency pinned by tag in the workspace `Cargo.toml`).
2. `PacketTimeIter` groups packets, and `Collector` (`collector.rs`) sorts them into per-product, per-granule `RdrData`. Granule boundaries come from `get_granule_start(iet, gran_len, base_time)` (`rdr.rs`). Time is IET microseconds, using the mission `base_time` from the config.
3. Each primary RDR product can be packed with other products (for example RVIRS or RCRIS packed with RNSCA spacecraft diary). `Collector` tracks `primary_ids` and `packed_ids` for this.
4. `Rdr` and `Meta` (`rdr.rs`) hold the static header, APID info, packet tracker and the HDF5 attribute metadata. `RdrData::compile` turns collected packets into an `Rdr` holding the binary blob for the dataset (common RDR layout, see `CommonRdr`).
5. `writer/` writes the HDF5 file (`create_rdr`, `write_rdr_meta`, `write_rdr_granule`). `writer/hdfc.rs` wraps low-level HDF5 calls that the `hdf5` crate does not cover.

Other subcommands: `aggr` combines RDRs into an aggregated RDR (`AggrMeta`), `dump` writes PDS packet files (`DumpType` in `command_dump.rs`; it can also dump the common RDR blob), `info` and `extract` print JSON metadata and structures, `config` prints a built-in config.

### Configuration

Per-satellite YAML in `rdr-lib/etc/{npp,j01,j02,j03,j04}.config.yaml` defines the satellite (id, `base_time`, `short_name`), the `rdrs` (primary product and `packed_with`) and the `products` (APIDs, `gran_len`, `short_name`, `type_id`). `Config::validate` checks that every `packed_with` id is a defined product.

- The configs are embedded in the binary at build time. A user can override with `--config <path>`. To add or change a satellite you must edit the YAML and also update the list in `rdr-lib/build.rs`, `config.rs` (`get_default_content`) and `parse_valid_satellite` in `rdr-cmd/src/main.rs`.
- `rdr-lib/tests/integration.rs` checks that every built-in config parses. Run it after YAML edits.
- When adding or fixing a sensor (OMPS, CERES and non-SCIENCE types are less complete), the config is usually where the fix goes. The CHANGELOG lists past config fixes.

## Conventions

- Update `CHANGELOG.md` under `[UNRELEASED]` (Keep a Changelog format) for user-visible changes.
- The untracked `cspp/`, `dexter/` and `rtstps/` directories are local scratch and comparison data (output from CSPP, RT-STPS and other tools), not part of the project. Do not commit them.
