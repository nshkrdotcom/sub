# Changelog

## [Unreleased]

- Run bounded Direct profiles under a renewable host guardian with `SubRemote.run/4`.
- Construct authenticated clients with `SubIndRemote.client/1` and local clients with `SubInd.Local.client/1`.
- Preserve one Session/Connection runtime while private adapters own TLS,
  Unix-socket and Windows bridge endpoint effects.
- Accept profile-authorized closed stdin and reject a peer plan that changes
  the requested input, output, limits, lease or arguments.

- Run resident services with bounded diagnostics, verified installations
  and recovery using the saved launch record.
- Inspect inventory without changing ownership. Recover interrupted namespace
  turnover and record operator reclamation in the audit log.
- Check the original lease before reservation and takeover. Deploy the
  controller and agent together. Retained sessions send an explicit null lease.
- Report truncation on the final read. Repeated or rejected acknowledgements
  leave the event sequence unchanged.
