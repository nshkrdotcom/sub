# Changelog

## [Unreleased]

- Capture a bounded result with `Sub.run/3`, stream stdout with
  `Sub.stream!/2` or accumulate a result with `Sub.reduce/4`.
- Start a command stream on first demand. Preserve caller exceptions and
  report incomplete input separately from the program’s exit status.
- Verify the native helper once per launch, cache the VM identity and
  send writes with explicit offsets immediately.
- Randomize Windows child pipe names and reserve no output bytes when
  both channels are discarded.
- Report truncation on the final read. Repeated or rejected acknowledgements
  leave the event sequence unchanged.
- Retire each grant directly without rebuilding the other session monitors.
