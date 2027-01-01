defmodule SubBuild.Release do
  @moduledoc false
  @stage ".sub-current-priv"
  @store ".sub-native-store"
  @binding :sub_current_native_assembly
  @products ["subd", "subd_ind"]

  def prepare!(%Mix.Release{} = release) do
    unless Mix.env() == :prod, do: Mix.raise("Sub release assembly requires MIX_ENV=prod")

    unless Map.has_key?(release.applications, :sub),
      do: Mix.raise("release does not contain :sub")

    mode = Mix.Tasks.Compile.SubNative.Native.mode()

    unless Keyword.get(release.options, :sub_native, mode) == mode,
      do: Mix.raise("release :sub_native differs from the exact native mode")

    root = Path.expand(release.path)
    File.mkdir_p!(Path.dirname(root))

    case File.mkdir(root) do
      :ok -> :ok
      {:error, reason} -> Mix.raise("release output must be fresh: #{inspect(reason)}")
    end

    binding = if mode == :none, do: :none, else: prepare_native!(release, root)
    %{release | options: Keyword.put(release.options, @binding, binding)}
  end

  defp prepare_native!(release, root) do
    case Application.load(:sub) do
      :ok -> :ok
      {:error, {:already_loaded, :sub}} -> :ok
      result -> Mix.raise("cannot load :sub: #{inspect(result)}")
    end

    {:ok, _} = Application.ensure_all_started(:telemetry)
    {:ok, _} = Application.ensure_all_started(:crypto)
    app = Map.fetch!(release.applications, :sub)
    version = app |> Keyword.fetch!(:vsn) |> to_string()
    source = app |> Keyword.fetch!(:path) |> to_string() |> Path.join("priv") |> Path.expand()
    stage = Path.join(root, @stage)
    File.mkdir!(stage)
    File.mkdir!(Path.join(stage, "manifests"))
    File.mkdir!(Path.join(root, @store))
    unless match?({:win32, _}, :os.type()), do: File.chmod!(Path.join(root, @store), 0o700)

    items =
      for product <- @products do
        {:ok, selected} = SubCore.Host.Artifact.verify(source, version, product)
        {:ok, receipt} = SubCore.Host.Artifact.receipt(source, version, product)
        pin = selected.manifest_sha256
        raw = regular!(Path.join([source, "manifests", pin <> ".json"]))
        true = digest(raw) == pin
        entry = selected.entry
        bytes = regular!(selected.path)
        true = digest(bytes) == entry["sha256"] and byte_size(bytes) == entry["size"]
        operational = Path.join([root, @store, version, entry["target"], entry["sha256"]])
        File.mkdir_p!(Path.join(operational, "manifests"))
        helper = Path.join(operational, Path.basename(selected.path))
        File.write!(helper, bytes, [:binary, :exclusive, :sync])
        unless match?({:win32, _}, :os.type()), do: File.chmod!(helper, 0o700)
        write_same!(Path.join([operational, "manifests", pin <> ".json"]), raw)
        write_same!(Path.join([stage, "manifests", pin <> ".json"]), raw)
        name = SubCore.Host.Artifact.manifest_name(product)

        retained =
          receipt |> Map.put("store_kind", "self") |> Map.put("store_root", ".") |> JSON.encode!()

        File.write!(Path.join(operational, name), retained, [:exclusive, :sync])

        current =
          receipt
          |> Map.put("store_kind", "release")
          |> Map.put("store_root", @store)
          |> JSON.encode!()

        File.write!(Path.join(stage, name), current, [:exclusive, :sync])
        true = regular!(helper) == bytes
        %{name: name, receipt: current, manifest_pin: pin, bytes: bytes, entry: entry}
      end

    %{version: version, items: items}
  end

  def finish!(%Mix.Release{} = release) do
    app = Map.fetch!(release.applications, :sub)
    version = app |> Keyword.fetch!(:vsn) |> to_string()
    priv = Path.join([release.path, "lib", "sub-#{version}", "priv"])

    case Keyword.fetch!(release.options, @binding) do
      :none ->
        for name <- [
              "native",
              "manifests",
              "test-fixtures" | Enum.map(@products, &SubCore.Host.Artifact.manifest_name/1)
            ],
            File.exists?(Path.join(priv, name)),
            do: Mix.raise("native :none release contains #{name}")

        if File.exists?(Path.join(release.path, @store)),
          do: Mix.raise("native :none release contains an operational store")

      %{version: ^version, items: items} ->
        # This is a fresh unpublished release assembly. Original operational
        # installations remain in their independent preparation store.
        File.rm_rf!(priv)
        File.rename!(Path.join(release.path, @stage), priv)

        for item <- items do
          true = regular!(Path.join(priv, item.name)) == item.receipt
          {:ok, verified} = SubCore.Host.Artifact.verify(priv, version, item.entry["product"])
          true = verified.sha256 == item.entry["sha256"]
          true = regular!(verified.path) == item.bytes
        end

        true = Enum.sort(File.ls!(priv)) == Enum.sort(["manifests" | Enum.map(items, & &1.name)])
    end

    %{release | options: Keyword.delete(release.options, @binding)}
  end

  defp regular!(path) do
    %File.Stat{type: :regular} = File.lstat!(path)
    File.read!(path)
  end

  defp write_same!(path, bytes) do
    case File.lstat(path) do
      {:error, :enoent} -> File.write!(path, bytes, [:exclusive, :sync])
      {:ok, %File.Stat{type: :regular}} -> true = File.read!(path) == bytes
      _ -> Mix.raise("release manifest path is not regular")
    end
  end

  defp digest(bytes), do: Base.encode16(:crypto.hash(:sha256, bytes), case: :lower)
end
