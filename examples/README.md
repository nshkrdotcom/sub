# Four modes in one VM

The [consumer](../integration/combined/mix.exs) depends on one public app, `:sub`. Qualification loads the example module. Call the function below to exercise real hosts. The [example](all_four.exs) runs Git locally and one approved closed-input command remotely, then queries both Independent owners without reserving work.

On Linux or in a signed Windows development shell, change into `integration/combined`, run `mix deps.get --check-locked` and start `iex -S mix`. Use Git on PATH, an [initialized local namespace](../apps/sub/guides/independent.md) and a [mixed agent](../apps/sub/guides/remote-agent.md) with an initialized namespace, observe and direct rights. Supply 16-byte namespace IDs and the same pinned route options used by both remote clients.

```elixir
c("../../examples/all_four.exs")
route = [route: {:agent, host}, routes: %{host => settings}]
AllFour.run(local_id, remote_id, route, "worker", ["report"])
```

For live launch, takeover and cleanup see the [integration witnesses](../integration/combined/README.md). Keep credentials and private namespace configuration outside the checkout.
