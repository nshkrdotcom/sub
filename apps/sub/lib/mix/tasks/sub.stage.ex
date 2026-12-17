defmodule Mix.Tasks.Sub.Stage do
  use Mix.Task
  use Boundary, classify_to: Sub.Mix
  alias Sub.Mix.Native
  @shortdoc "Stage a self-contained executable-only Hex source distribution"
  @members ~w(protocol guardian-core platform ipc spool subd)
  @files ~w(lib scripts mix.exs README.md LICENSE CHANGELOG.md guides NOTICE .formatter.exs)
  @impl true
  def run(args) do
    if System.get_env("SUB_DEV_SIGNING") == "required",
      do: Mix.raise("release staging must run outside the personal development signing session")

    {opts, [], []} =
      OptionParser.parse(args,
        strict: [output: :string, manifest: :string, assets: :string, bundle: :boolean]
      )

    source = Native.root()
    workspace = Path.expand("../../native", source)
    out = Path.expand(opts[:output] || Mix.raise("--output is required"))
    manifest_path = Path.expand(opts[:manifest] || Mix.raise("--manifest is required"))
    assets = Path.expand(opts[:assets] || Mix.raise("--assets is required"))
    if File.exists?(out), do: Mix.raise("stage output must not already exist")
    manifest = Native.manifest!(manifest_path)

    Enum.each(Native.targets(), fn t ->
      asset = Native.entry!(manifest, t)
      Native.verify!(Path.join(assets, asset["name"]), asset)
    end)

    Code.require_file("scripts/prerequisites.exs", source)

    report =
      case apply(Sub.Dev.Prerequisites, :check, [:source_build, %{}]) do
        {:ok, r} -> r
        {:error, e} -> Mix.raise(e)
      end

    File.mkdir!(out)

    try do
      Enum.each(@files, fn f -> File.cp_r!(Path.join(source, f), Path.join(out, f)) end)
      File.cp!(Path.expand("../../.tool-versions", source), Path.join(out, ".tool-versions"))
      dest = Path.join(out, "native")
      File.mkdir_p!(Path.join(dest, "crates"))

      Enum.each(@members, fn member ->
        File.cp_r!(Path.join([workspace, "crates", member]), Path.join([dest, "crates", member]))
      end)

      File.cp!(
        Path.join(workspace, "rust-toolchain.toml"),
        Path.join(dest, "rust-toolchain.toml")
      )

      lock = File.read!(Path.join(workspace, "Cargo.lock"))
      # The excluded workspace packages have no exclusive third-party dependencies.
      # Keep the exact verified resolution; locked metadata below fails if that changes.
      lock =
        lock
        |> String.split("\n[[package]]\n")
        |> Enum.reject(fn block ->
          String.starts_with?(block, [~s(name = "sub-fixture"\n), ~s(name = "transport-nif"\n)])
        end)
        |> Enum.join("\n[[package]]\n")

      File.write!(Path.join(dest, "Cargo.lock"), lock)
      members = JSON.encode!(Enum.map(@members, &"crates/#{&1}"))

      cargo =
        File.read!(Path.join(workspace, "Cargo.toml"))
        |> String.replace(~r/^members = .*$/m, "members = " <> members)
        |> String.replace(~r/^default-members = .*$/m, "default-members = " <> members)

      File.write!(Path.join(dest, "Cargo.toml"), cargo)

      Native.cargo!(%{report | workspace: dest}, [
        "metadata",
        "--locked",
        "--offline",
        "--format-version",
        "1"
      ])

      File.mkdir_p!(Path.join(out, "priv/artifacts"))
      File.cp!(manifest_path, Path.join(out, "priv/native-manifest.json"))

      if Keyword.get(opts, :bundle, true) do
        Enum.each(Native.targets(), fn t ->
          asset = Native.entry!(manifest, t)

          File.cp!(
            Path.join(assets, asset["name"]),
            Path.join([out, "priv/artifacts", asset["name"]])
          )
        end)
      end

      Mix.shell().info(
        "Staged #{out}. Run mix hex.build in this directory and verify the extracted package on both native targets."
      )
    rescue
      e ->
        File.rm_rf(out)
        reraise e, __STACKTRACE__
    end
  end
end
