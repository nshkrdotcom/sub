# Changelog

## [Unreleased]

- Stream command output with `Sub.stream!/2` or keep the final result with
  `Sub.reduce/4`. Both accept binary or enumerable input and drain stderr concurrently.

- Add bounded Direct commands with concurrent stdin, stdout and stderr handling.
- Verify once per direct launch, cache the VM identity and send explicit-offset writes immediately.
- Randomize Windows child pipe names and remove output reservations for full discard.
- Add resident services, bounded diagnostics, verified installation bindings,
  read-only inventory, interrupted turnover recovery and audited reclamation.
