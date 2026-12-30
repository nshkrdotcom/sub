# Changelog

## [Unreleased]

- Own local Independent artifacts, compiler, namespace management and IPC in
  `:sub_ind`, using the shared `SubInd` controller and contract identities.
- Add effect-free `SubInd.Local.client/0` and `/1` with explicit provider binding.
- Support custody without managed interaction and selected-stream or hybrid
  workloads while preserving local recovery and retained installation checks.
