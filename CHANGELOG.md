# Changelog

## [Unreleased]

See the [Direct](apps/sub/CHANGELOG.md), [Independent](apps/sub_ind/CHANGELOG.md)
and [local provider](apps/sub_ind_local/CHANGELOG.md)
changelogs for API and deployment details.

- Split the BEAM-only Independent controller from its explicit local provider.
  Local callers use `SubIndLocal.client/0,1`; implicit local construction is removed.
- Move native compiler and installation ownership to `:sub_ind_local`, keeping
  the `subd_ind` binary identity and original recovery records intact.
- Separate native custody, interaction, wire and guardian ownership into eight
  private crates. Closed stdin with discarded output uses no managed I/O engine.
- Authorize remote closed stdin through an exactly pinned profile and validate
  the returned layout before preparation. Pipe remains the profile default.
- Assemble four ordinary Mix products with isolated native inputs, locked
  projections and explicit detached consumers. No Weld integration is included.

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
