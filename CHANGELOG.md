# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.0-beta.6]

### Fixed

- Bug compiling RdrData causing corrupt RDRs

### Added

- Add support for dumping the common rdr blob to level0

### Changed

- Added/fixed OMPS RDR configs
- extract: Don't bail when rdr fails to decode
- updated ccsds dep to 0.2.0-beta.12
- Remove supoprt for `max_expected`. RDRs now set packets reserved to the number 
  of packets received.

## [v0.1.0-beta.5] 2025-03-01

Initial release w/ changelog
