defmodule SubBuild.Release do
  @moduledoc false

  # A release is a fresh assembly output, never an in-place update of a live
  # installation. Mix may copy all of the build priv directory during assemble.
  # Stage the two authorized files first, then replace only that fresh copy.
  @stage ".sub-current-priv"
  @binding :sub_current_native_assembly
  @manifest "installed-native.json"

  def prepare!(%Mix.Release{} = release) do
    unless Mix.env() == :prod, do: Mix.raise("Sub release assembly requires MIX_ENV=prod")
    expected = Keyword.fetch!(release.options, :sub_products) |> Enum.sort()

    actual =
      Enum.filter(
        [
          :sub_core,
          :sub_host,
          :sub_agent,
          :sub_ind_core,
          :sub,
          :sub_ind,
          :sub_remote,
          :sub_ind_remote
        ],
        &Map.has_key?(release.applications, &1)
      )
      |> Enum.sort()

    unless actual == expected and :sub_core in actual,
      do:
        Mix.raise(
          "unexpected Sub application set: #{inspect(actual)}; expected #{inspect(expected)}"
        )

    products = Enum.filter([:sub, :sub_ind], &(&1 in actual))
    root = Path.expand(release.path)
    File.mkdir_p!(Path.dirname(root))

    case File.mkdir(root) do
      :ok -> :ok
      {:error, reason} -> Mix.raise("release output must be new: #{inspect(reason)}")
    end

    bindings = Enum.map(products, &prepare_product(release, &1, root))
    %{release | options: Keyword.put(release.options, @binding, bindings)}
  end

  defp prepare_product(release, product, root) do
    unless Mix.env() == :prod, do: Mix.raise("Sub release assembly requires MIX_ENV=prod")

    case Application.load(product) do
      :ok -> :ok
      {:error, {:already_loaded, ^product}} -> :ok
      other -> Mix.raise("cannot load current Sub application: #{inspect(other)}")
    end

    {:ok, _} = Application.ensure_all_started(:telemetry)
    {:ok, _} = Application.ensure_all_started(:crypto)
    app = Map.fetch!(release.applications, product)
    version = app |> Keyword.fetch!(:vsn) |> to_string()
    source = app |> Keyword.fetch!(:path) |> to_string() |> Path.join("priv") |> Path.expand()
    %File.Stat{type: :directory} = File.lstat!(source)

    executable = if product == :sub, do: "subd", else: "subd_ind"
    {:ok, %{path: helper, sha256: digest}} = SubCore.Host.Artifact.installed(product, executable)

    helper = Path.expand(helper)
    true = same_path?(Path.dirname(Path.dirname(helper)), source)
    raw = read_manifest!(source)
    manifest = JSON.decode!(raw)
    name = Path.basename(helper)

    %{"schema" => 1, "name" => ^name, "sha256" => ^digest, "package_version" => ^version} =
      manifest

    # Mix copies priv recursively. Reject linked/special residue rather than
    # following it. Historical file contents are not interpreted or selected.
    plain_tree!(source)
    stage = Path.join(root, @stage <> Atom.to_string(product))
    File.mkdir!(stage)
    File.mkdir!(Path.join(stage, "native"))
    File.write!(Path.join(stage, @manifest), raw, [:exclusive])
    File.cp!(helper, Path.join([stage, "native", name]))
    verify_copy!(stage, raw, manifest)
    true = read_manifest!(source) == raw

    %{product: product, source: source, version: version, raw: raw, manifest: manifest}
  end

  def finish!(%Mix.Release{} = release) do
    for binding <- Keyword.fetch!(release.options, @binding), do: finish_product(release, binding)

    for product <- [:sub_core, :sub_host, :sub_agent, :sub_ind_core, :sub_remote, :sub_ind_remote],
        Map.has_key?(release.applications, product) do
      app = Map.fetch!(release.applications, product)
      version = app |> Keyword.fetch!(:vsn) |> to_string()
      priv = Path.join([release.path, "lib", "#{product}-#{version}", "priv"])

      if File.exists?(Path.join(priv, @manifest)) or File.dir?(Path.join(priv, "native")),
        do: Mix.raise("BEAM-only application contains native assets: #{product}")
    end

    %{release | options: Keyword.delete(release.options, @binding)}
  end

  defp finish_product(release, %{
         product: product,
         source: source,
         version: version,
         raw: raw,
         manifest: manifest
       }) do
    root = Path.expand(release.path)
    stage = Path.join(root, @stage <> Atom.to_string(product))
    lib = Path.join(root, "lib")
    app = Path.join(lib, "#{product}-#{version}")
    priv = Path.join(app, "priv")

    for dir <- [root, lib, app, priv, stage] do
      %File.Stat{type: :directory} = File.lstat!(dir)
    end

    false = same_path?(priv, source)
    true = read_manifest!(source) == raw
    verify_copy!(stage, raw, manifest)

    # Only the newly assembled copy is replaced. Never remove build-cache
    # helpers, receipts, a previous release, or a running executable.
    File.rm_rf!(priv)
    File.rename!(stage, priv)
    verify_copy!(priv, raw, manifest)
    Mix.shell().info("SUB_RELEASE_CURRENT_NATIVE #{manifest["sha256"]}")
  end

  defp verify_copy!(dir, raw, %{"name" => name} = manifest) do
    %File.Stat{type: :directory} = File.lstat!(dir)
    true = Enum.sort(File.ls!(dir)) == [@manifest, "native"]
    native = Path.join(dir, "native")
    %File.Stat{type: :directory} = File.lstat!(native)
    true = File.ls!(native) == [name]
    true = read_manifest!(dir) == raw
    helper = Path.join(native, name)
    true = File.stat!(helper).size == manifest["size"]

    true =
      Base.encode16(:crypto.hash(:sha256, File.read!(helper)), case: :lower) == manifest["sha256"]

    %File.Stat{type: :regular, mode: mode} = File.lstat!(helper)
    true = match?({:win32, _}, :os.type()) or :erlang.band(mode, 0o100) != 0
    :ok
  end

  defp read_manifest!(dir) do
    path = Path.join(dir, @manifest)
    %File.Stat{type: :regular, size: size} = File.lstat!(path)
    true = size in 1..8192
    {:ok, bytes} = File.open(path, [:read, :binary], &IO.binread(&1, size + 1))
    true = is_binary(bytes) and byte_size(bytes) == size
    bytes
  end

  defp plain_tree!(path) do
    case File.lstat!(path) do
      %File.Stat{type: :regular} ->
        :ok

      %File.Stat{type: :directory} ->
        Enum.each(File.ls!(path), &plain_tree!(Path.join(path, &1)))

      _ ->
        Mix.raise("linked or special file in build priv: #{Path.basename(path)}")
    end
  end

  defp same_path?(left, right) do
    if match?({:win32, _}, :os.type()),
      do: String.downcase(left) == String.downcase(right),
      else: left == right
  end
end
