<p align="center">
  <img src="assets/sub.svg" alt="Sub" width="200">
</p>

# Sub

Contained local and remote subprocesses for Elixir, shipped as **one single Hex package (`:sub`)** with strict internal module boundaries and zero-Rust opt-out for remote-only controllers.

## Four execution modes, one dependency

Add `{:sub, "~> 0.1.0"}` to `mix.exs`:

| Mode | Public API | Custody & native host |
| --- | --- | --- |
| **Local Direct** | `Sub.run/3`, `Sub.stream!/2`, `Sub.reduce/4`, `Sub.spawn/3` | VM-coupled `subd` guardian (`priv/installed-subd.json`), Linux cgroup/PGID or Windows Job Object |
| **Local Independent** | `SubInd.Local.client/0,1` + `SubInd.*` | Crash-recoverable `subd_ind` guardian (`priv/installed-subd_ind.json`) with private namespaces, leases, and reclaim |
| **Remote Direct** | `SubRemote.client/1`, `SubRemote.run/4` | Authenticated mTLS `sub-agent` (`direct` feature), closed-stdin bounded capture |
| **Remote Independent** | `SubIndRemote.client/1` + `SubInd.*` | Authenticated mTLS `sub-agent` (`independent` feature) + remote `subd_ind` |

### Zero-Rust remote-only controllers

For BEAM controllers that only talk to remote `sub-agent` hosts and should neither require Cargo/Rust nor ship local binaries in their OTP release:

```elixir
# config/config.exs
config :sub, native: false
```

(Or set `SUB_NATIVE_MODE=none` at build time.) `mix compile` and `mix release` succeed with Cargo/rustc/rustup absent from `PATH` and ship zero `priv/native/` files; local native calls fail closed with `:artifact_missing`.

## Logo variations (`assets/`)

All four SVG logo variations live in `assets/`:
- `assets/sub.svg` — primary Sub mark
- `assets/sub-independent.svg` — Independent variation
- `assets/sub-remote.svg` — Remote Direct variation
- `assets/sub-independent-remote.svg` — Remote Independent variation

## Verification

```sh
mix ci               # locked deps, format check, strict Boundary + ExUnit (--warnings-as-errors)
mix qualify --routine # Rust workspace checks + feature closures + Elixir CI
mix qualify          # Full Rust + slow/measurement/network Elixir + local & no-Rust remote releases + detached source archive
```

On Windows, run inside a development-signed session:

```powershell
.\scripts\dev.ps1 -Run { mix.bat qualify --routine }
```

## Guides & Docs

- [Getting started](guides/getting-started.md)
- [Direct sessions](guides/sessions.md)
- [Independent custody](guides/independent.md)
- [Crash recovery](guides/recovery.md)
- [Remote agent](guides/remote-agent.md)
- [Windows networking](guides/windows-networking.md)

## License

MIT — see [LICENSE](LICENSE).
