# Changelog

## [Unreleased]

- Split the BEAM-only controller from the explicitly installed local provider.
  `SubInd.Client.new/1` requires an agent route; local callers use
  `SubIndLocal.client/0` or `/1` and move namespace configuration to the provider.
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
