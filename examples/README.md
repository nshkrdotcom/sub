# Examples

Run all four execution modes (`Sub`, `SubInd` local, `SubRemote`, `SubIndRemote`) from the single `:sub` package:

```sh
iex -S mix
```

```elixir
c("examples/all_four.exs")
AllFour.run(local_ns, remote_ns, route, profile, args)
```
