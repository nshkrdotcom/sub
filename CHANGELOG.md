# Changelog

## [Unreleased]

See the [Direct](apps/sub/CHANGELOG.md) and [Independent](apps/sub_ind/CHANGELOG.md)
changelogs for API and deployment details.

- Share lazy session reads across both products. Return credit on the next
  demand when requested and leave the last item unacknowledged on halt.
- Expose read truncation and avoid redundant events on duplicate or rejected ACKs.
- Reuse native scratch space to assemble output chunks.
- Verify the original lease before an agent reserves a session or changes its controller.

- Add bounded Direct commands with concurrent stdin, stdout and stderr handling.
- Verify once per direct launch, cache the VM identity and send explicit-offset writes immediately.
- Randomize Windows child pipe names and remove output reservations for full discard.
- Add resident services, bounded diagnostics, verified installation bindings,
  read-only inventory, interrupted turnover recovery and audited reclamation.
