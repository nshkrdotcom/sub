# Changelog

## [Unreleased]

- Separate exact native custody from optional managed interaction. A closed
  input and discarded outputs retain full stop and cleanup evidence with no
  managed stream engine or drain timer.
- Commit both acquired resource halves before fallible observations, and
  recheck the original VM and launch budget after preparation.
- Scope native build helpers and installed artifacts to the Direct compiler;
  detached source packages carry their own approved build inputs.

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
