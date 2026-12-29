# Core-only consumer

This detached consumer contains `sub_core` alone. Its release check encodes
and decodes a production wire frame, then checks that neither execution
product nor the local provider is loaded. It has no native compiler or helper.

The workspace `sources` and `releases` qualification commands build and run
this consumer from their own roots. Use `elixir scripts/qualify.exs assemble OUT`
to produce a portable core package and an explicit staged consumer for the
unpublished version. The generated path override is qualification input,
not a claim that the package is available from a registry.
