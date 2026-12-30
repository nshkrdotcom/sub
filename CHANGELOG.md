# Changelog

## [Unreleased]

See the [public app](apps/sub/CHANGELOG.md) and [Independent controller](core/sub_ind_core/CHANGELOG.md) changelogs.

- Split the BEAM-only Independent controller from its explicit local provider.
  Use `SubInd.Local.client()` locally and `SubIndRemote.client/1` for authenticated hosts.
- Run remote Direct commands with `SubRemote.run/4` under renewable host authority.
  Independent runtime resources start on demand.
- Move native compiler and installation ownership to `:sub`, keeping
  the `subd_ind` binary identity and original recovery records intact.
- Separate native custody, interaction, wire and guardian ownership into eight
  private crates. Closed stdin with discarded output uses no managed I/O engine.
- Authorize remote closed stdin through an exactly pinned profile and validate
  the returned layout before preparation. Pipe remains the profile default.
- Assemble a single source archive containing apps/sub and four core projects. Verify local and remote-only releases from the unpacked archive.

- Share lazy session reads across custody modes. Return credit on the next
  demand when requested and leave the last item unacknowledged on halt.
- Expose read truncation and avoid redundant events on duplicate or rejected ACKs.
- Reuse native scratch space to assemble output chunks.
- Verify the original lease before an agent reserves a session or changes its controller.

- Add bounded Direct commands with concurrent stdin, stdout and stderr handling.
- Verify once per direct launch, cache the VM identity and send explicit-offset writes immediately.
- Randomize Windows child pipe names and remove output reservations for full discard.
- Add resident services, bounded diagnostics, verified installation bindings,
  read-only inventory, interrupted turnover recovery and audited reclamation.
