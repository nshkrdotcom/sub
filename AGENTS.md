# Sub development

## Active scope

The root `mix.exs` (`blitz_workspace`) is authoritative: `projects` lists
routine QC; its comments identify active qualification-only fixtures. Other
child Mix projects are future work. Keep them out of active dependencies, shared
tests, CI, formatting and analysis. Future projects may run their own tests.
Promote a project only after its implemented integration is reviewed.

Preserve asynchronous tests, causal synchronization and the separate Direct and
Independent custody contracts. Use the existing native development signing and
qualification commands; do not bypass artifact verification.
