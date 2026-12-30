defmodule SubBuild.Release do
  @moduledoc false

  @stage ".sub-current-priv"
  @binding :sub_current_native_assembly
  @binaries ["subd", "subd_ind"]

  def prepare!(%Mix.Release{} = release) do
    unless Mix.env() == :prod, do: Mix.raise("Sub release assembly requires MIX_ENV=prod")

    unless Map.has_key?(release.applications, :sub),
      do: Mix.raise("Sub release assembly requires :sub in release applications")

    native? = Mix.Tasks.Compile.SubNative.Native.native_enabled?()

    unless Keyword.get(release.options, :sub_native, native?) == native?,
      do: Mix.raise("release :sub_native disagrees with Sub native build mode")

    root = Path.expand(release.path)
    File.mkdir_p!(Path.dirname(root))

    case File.mkdir(root) do
      :ok -> :ok
      {:error, reason} -> Mix.raise("release output must be new: #{inspect(reason)}")
    end

    binding = if native?, do: prepare_native!(release, root), else: :none
    %{release | options: Keyword.put(release.options, @binding, {native?, binding})}
  end

  defp prepare_native!(release, root) do
    case Application.load(:sub) do
      :ok -> :ok
      {:error, {:already_loaded, :sub}} -> :ok
      other -> Mix.raise("cannot load :sub application: #{inspect(other)}")
    end

    {:ok, _} = Application.ensure_all_started(:telemetry)
    {:ok, _} = Application.ensure_all_started(:crypto)
    app = Map.fetch!(release.applications, :sub)
    version = app |> Keyword.fetch!(:vsn) |> to_string()
    source = app |> Keyword.fetch!(:path) |> to_string() |> Path.join("priv") |> Path.expand()
    %File.Stat{type: :directory} = File.lstat!(source)
    plain_tree!(source)

    stage = Path.join(root, @stage)
    File.mkdir!(stage)
    File.mkdir!(Path.join(stage, "native"))

    items =
      for binary <- @binaries do
        {:ok, %{path: helper, sha256: digest}} = SubCore.Host.Artifact.installed(:sub, binary)
        helper = Path.expand(helper)
        true = same_path?(Path.dirname(Path.dirname(helper)), source)
        mfile = "installed-#{binary}.json"
        raw = read_regular!(Path.join(source, mfile))
        manifest = JSON.decode!(raw)
        name = Path.basename(helper)

        %{
          "schema" => 1,
          "product" => ^binary,
          "name" => ^name,
          "sha256" => ^digest,
          "package_version" => ^version
        } = manifest

        File.write!(Path.join(stage, mfile), raw, [:exclusive])
        File.cp!(helper, Path.join([stage, "native", name]))
        verify_copy!(stage, mfile, raw, manifest)
        %{binary: binary, mfile: mfile, raw: raw, manifest: manifest}
      end

    %{source: source, version: version, items: items}
  end

  def finish!(%Mix.Release{} = release) do
    case Keyword.fetch!(release.options, @binding) do
      {true, binding} ->
        finish_native!(release, binding)

      {false, :none} ->
        app = Map.fetch!(release.applications, :sub)
        version = app |> Keyword.fetch!(:vsn) |> to_string()
        priv = Path.join([release.path, "lib", "sub-#{version}", "priv"])

        if File.dir?(Path.join(priv, "native")) or
             Enum.any?(@binaries, &File.exists?(Path.join(priv, "installed-#{&1}.json"))) do
          Mix.raise("remote-only :sub release unexpectedly contains native assets in #{priv}")
        end
    end

    %{release | options: Keyword.delete(release.options, @binding)}
  end

  defp finish_native!(release, %{source: source, version: version, items: items}) do
    root = Path.expand(release.path)
    stage = Path.join(root, @stage)
    target = Path.join([root, "lib", "sub-#{version}", "priv"])
    File.rm_rf!(target)
    File.rename!(stage, target)

    for %{mfile: mfile, raw: raw, manifest: manifest} <- items do
      verify_copy!(target, mfile, raw, manifest)
      true = read_regular!(Path.join(source, mfile)) == raw
    end

    expected_top = Enum.sort(["native" | Enum.map(items, & &1.mfile)])
    true = Enum.sort(File.ls!(target)) == expected_top
    expected_bins = Enum.sort(Enum.map(items, & &1.manifest["name"]))
    true = Enum.sort(File.ls!(Path.join(target, "native"))) == expected_bins
  end

  defp verify_copy!(priv, mfile, raw, manifest) do
    true = read_regular!(Path.join(priv, mfile)) == raw
    helper = Path.join([priv, "native", manifest["name"]])
    bytes = read_regular!(helper)
    size = manifest["size"]
    digest = manifest["sha256"]
    true = byte_size(bytes) == size
    true = Base.encode16(:crypto.hash(:sha256, bytes), case: :lower) == digest

    unless match?({:win32, _}, :os.type()) do
      %File.Stat{mode: mode} = File.lstat!(helper)
      true = Bitwise.band(mode, 0o100) != 0
    end
  end

  defp read_regular!(path) do
    %File.Stat{type: :regular} = File.lstat!(path)
    File.read!(path)
  end

  defp plain_tree!(dir) do
    for name <- File.ls!(dir) do
      path = Path.join(dir, name)

      case File.lstat!(path) do
        %File.Stat{type: :regular} -> :ok
        %File.Stat{type: :directory} -> plain_tree!(path)
        %File.Stat{type: other} -> Mix.raise("refusing #{other} in priv tree: #{path}")
      end
    end
  end

  defp same_path?(a, b) do
    if match?({:win32, _}, :os.type()),
      do: String.downcase(Path.expand(a)) == String.downcase(Path.expand(b)),
      else: Path.expand(a) == Path.expand(b)
  end
end
