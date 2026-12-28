# Changelog

## [Unreleased]

- Run resident services with bounded diagnostics, verified installations
  and recovery using the saved launch record.
- Inspect inventory without changing ownership. Recover interrupted namespace
  turnover and record operator reclamation in the audit log.
- Check the original lease before reservation and takeover. Deploy the
  controller and agent together. Retained sessions send an explicit null lease.
- Report truncation on the final read. Repeated or rejected acknowledgements
  leave the event sequence unchanged.
