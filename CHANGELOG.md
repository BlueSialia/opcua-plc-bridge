# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.3.1] - 2026-12-30

### Fixed

- **ci:** Gate release PR on release success

## [0.3.0] - 2026-12-30

### Added

- **runtime:** Expose bit offsets for boolean tag mappings

- **driver-modbus:** Write coils and preserve bits in boolean holding registers


### Changed

- Release 0.3.0

- **build:** Pin container Rust toolchain and use locked builds

- **driver-modbus:** Preserve structured Modbus exception codes

- **drivers:** Remove unused keepalive and scheduling configuration [**BREAKING**]

- **opcua-server:** Remove unsupported application and session settings [**BREAKING**]

- **core-model:** Remove unreachable tag staleness configuration [**BREAKING**]

- Replace chrono with time

- **deps:** Update tokio to 1.54.1


### Documentation

- Document fail-closed security and bounded write behavior


### Fixed

- **ci:** Cap pre-1.0 breaking bumps to minor

- **e2e:** Repair chaos test configuration

- **opcua-server:** Stop the runner when ServerHandle is dropped or waited

- **opcua-server:** Reject duplicate derived NodeId strings

- **opcua-server:** Fail startup when the listener cannot be bound

- **runtime:** Log PLC health transitions instead of storing unread events

- **runtime:** Reject ambiguous Modbus address ranges

- **driver-fins:** Drop connection on malformed write responses

- **driver-fins:** Isolate end-code failures in coalesced groups with bounded retries

- **driver-fins:** Keep per-tag read errors and end codes local

- **drivers:** Zero-pad short String and ByteString writes

- **driver-modbus:** Isolate configuration exceptions with bounded splitting

- **driver-modbus:** Read coils with bit offsets and preserve mapping boundaries

- **opcua-server:** Bound write admission and decouple confirmation [**BREAKING**]

- **drivers:** Expire abandoned writes before PLC I/O [**BREAKING**]

- **driver-fins:** Bound FINS/TCP I/O and reconnect attempts [**BREAKING**]

- **driver-fins:** Implement conformant FINS/TCP framing

- **runtime:** Cancel polling and bound shutdown waits

- Report unavailable tag values as non-Good

- **runtime:** Reject writes outside configured PLC mappings [**BREAKING**]

- **opcua-server:** Fail closed on unsupported security settings [**BREAKING**]

## [0.2.3] - 2026-10-21

### Changed

- Release 0.2.3

- **deps:** Update chacha20 to 0.10.2

- Add Nix and Mise development environment


### Fixed

- Standardize Rust toolchain and release flow

## [0.2.2] - 2026-07-11

### Changed

- Release 0.2.2

- Remove stale wit-bindgen and windows-sys skip entries

- Update Rust dependencies and README formatting

- Use awk to extract release notes instead of git-cliff

- Measure compile time with cargo-bloat to compile only once


### Fixed

- Add certificate rejection store and PLC connection tuning options

## [0.2.1] - 2026-05-31

### Added

- Rename gateway to bridge in e2e-tests


### Changed

- Release 0.2.1

- Move `apply_byte_order` function to driver-common

- Extract common byte-order parsing into helper function

- Extract driver setup and OPC UA config into dedicated helpers

- Remove unused cargo.toml and native feature

- Add Docker container build and push to release workflow

- Improve binary check and release workflows

- Set workflow permissions explicitly


### Documentation

- Add ´#![warn(missing_docs)]` and docs to all crates


### Fixed

- Use bounded channel and log dropped events

- Skip decode when tag definition is missing in registry

- Gracefully shut down write bridge thread

- Log health channel send errors instead of ignoring them

- Add trace log for clock skew detection in tag staleness check

- Prevent overflow when advancing modbus chunk_start

- Use relaxed ordering for sid counter increment

## [0.2.0] - 2026-05-31

### Added

- Initial release


### Changed

- Release 0.2.0

