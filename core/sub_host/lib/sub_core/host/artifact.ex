defmodule SubCore.Host.Artifact do
  @moduledoc false
  alias SubCore.Contract.Error
  @max_manifest 65_536
  alias SubCore.Host.NativeManifest
  @max_bytes 64 * 1024 * 1024

  def installed(app, product, deadline \\ System.monotonic_time(:millisecond) + 10_000) do
    started = System.monotonic_time()

    result =
      verify(
        to_string(:code.priv_dir(app)),
        to_string(Application.spec(app, :vsn)),
        product,
        deadline
      )

    outcome =
      case result do
        {:ok, _} -> :ok
        {:error, %Error{code: code}} -> code
      end

    platform =
      case target() do
        {:ok, name} -> name
        _ -> :unsupported
      end

    :telemetry.execute(
      [app, :artifact, :verify],
      %{duration: System.monotonic_time() - started},
      %{target: platform, outcome: outcome}
    )

    result
  end

  def target do
    arch = :erlang.system_info(:system_architecture) |> List.to_string()

    case target(:os.type(), arch, :erlang.system_info(:wordsize)) do
      {:ok, _} = result -> result
      {:error, _} -> unsupported()
    end
  end

  def target({:win32, _}, arch, 8) do
    cond do
      String.contains?(arch, ["aarch64", "arm64"]) -> {:ok, "aarch64-pc-windows-msvc"}
      String.contains?(arch, ["x86_64", "amd64"]) -> {:ok, "x86_64-pc-windows-msvc"}
      true -> {:error, "unsupported Windows architecture"}
    end
  end

  def target({:unix, :linux}, arch, 8) do
    cond do
      String.contains?(arch, "musl") -> {:error, "unsupported Linux ABI"}
      String.starts_with?(arch, ["aarch64", "arm64"]) -> {:ok, "aarch64-unknown-linux-gnu"}
      String.starts_with?(arch, "x86_64") -> {:ok, "x86_64-unknown-linux-gnu"}
      true -> {:error, "unsupported Linux architecture"}
    end
  end

  def target(_, _, _),
    do: {:error, "native targets require Linux GNU or Windows MSVC, x86_64 or aarch64"}

  defp unsupported, do: {:error, Error.new(:unsupported_platform, :artifact)}

  def manifest_name(product) when product in ["subd", "subd_ind", "sub-agent"],
    do: "installed-#{product}.json"

  def verify(dir, version, product, deadline \\ System.monotonic_time(:millisecond) + 10_000) do
    with {:ok, target} <- target(),
         {:ok, receipt} <- receipt(dir, version, product),
         pin = receipt["manifest_sha256"],
         {:ok, manifest_path} <- plain_path(dir, ["manifests", pin <> ".json"]),
         {:ok, manifest_raw, _} <- read_regular(manifest_path, @max_manifest, :manifest),
         true <- digest(manifest_raw) == pin,
         {:ok, manifest} <- NativeManifest.decode(manifest_raw),
         {:ok, entry} <-
           NativeManifest.select(manifest, product, target, receipt["variant"], version),
         true <- entry["sha256"] == receipt["sha256"],
         {:ok, store} <- store_root(dir, receipt),
         {:ok, path} <-
           plain_path(store, [
             version,
             target,
             entry["sha256"],
             NativeManifest.installed_name(entry)
           ]),
         :ok <- recheck(%{path: path, target: target, entry: entry}, deadline) do
      {:ok,
       %{
         path: path,
         sha256: entry["sha256"],
         manifest_sha256: pin,
         target: target,
         product: product,
         variant: entry["variant"],
         manifest: manifest,
         entry: entry
       }}
    else
      {:error, %Error{}} = error -> error
      _ -> integrity(:manifest_identity)
    end
  end

  # Revalidate the selected immutable installation when it is used again. A
  # current package switch never substitutes a different helper for old work.
  def recheck(%{path: path, entry: entry}, _deadline) do
    verify_helper(path, entry["size"], entry["sha256"])
  end

  def recheck(_, _), do: integrity(:pinned_helper_identity)

  def receipt(dir, version, product) do
    with {:ok, target} <- target(),
         {:ok, raw, _} <- read_regular(Path.join(dir, manifest_name(product)), 4096, :receipt),
         {:ok, receipt} <- SubCore.Wire.Codec.decode(raw),
         :ok <- receipt_identity(receipt, version, target, product) do
      {:ok, receipt}
    else
      {:error, %Error{}} = error -> error
      _ -> integrity(:receipt_identity)
    end
  end

  # Standalone bundles have no authenticated Hex package context: require the
  # separately approved digest as an explicit argument before reading assets.
  def verify_bundle(dir, raw, approved_digest, version, product, target, variant) do
    with true <- NativeManifest.hash?(approved_digest) and digest(raw) == approved_digest,
         {:ok, manifest} <- NativeManifest.decode(raw),
         {:ok, entry} <- NativeManifest.select(manifest, product, target, variant, version),
         {:ok, path} <- plain_path(dir, [entry["name"]]),
         :ok <- verify_helper(path, entry["size"], entry["sha256"]) do
      {:ok, %{path: path, entry: entry, manifest: manifest, manifest_sha256: approved_digest}}
    else
      {:error, %Error{}} = error -> error
      _ -> integrity(:bundle_identity)
    end
  end

  defp receipt_identity(
         %{
           "schema" => "sub.native-installed/2",
           "family_version" => version,
           "target" => target,
           "product" => product,
           "variant" => variant,
           "manifest_sha256" => manifest_hash,
           "sha256" => hash,
           "store_kind" => kind,
           "store_root" => root
         } = receipt,
         version,
         target,
         product
       )
       when map_size(receipt) == 9 do
    if NativeManifest.identifier?(variant) and NativeManifest.hash?(manifest_hash) and
         NativeManifest.hash?(hash) and valid_store?(kind, root),
       do: :ok,
       else: integrity(:receipt_identity)
  end

  defp receipt_identity(_, _, _, _), do: integrity(:receipt_identity)

  defp valid_store?("absolute", root),
    do:
      is_binary(root) and byte_size(root) in 1..4096 and
        not String.contains?(root, <<0>>) and Path.type(root) == :absolute and
        Path.expand(root) == root

  defp valid_store?("release", ".sub-native-store"), do: true
  defp valid_store?("self", "."), do: true
  defp valid_store?(_, _), do: false

  defp store_root(_dir, %{"store_kind" => "absolute", "store_root" => root}), do: {:ok, root}

  defp store_root(dir, %{"store_kind" => "release", "store_root" => ".sub-native-store"}),
    do: {:ok, Path.join(Path.expand("../../..", dir), ".sub-native-store")}

  defp store_root(dir, %{"store_kind" => "self", "store_root" => "."}),
    do: {:ok, Path.expand("../../..", dir)}

  defp store_root(_, _), do: integrity(:installation_store)

  defp plain_path(root, components) do
    with {:ok, %File.Stat{type: :directory}} <- File.lstat(root) do
      Enum.reduce_while(Enum.with_index(components), {:ok, root}, fn {name, index},
                                                                     {:ok, parent} ->
        path = Path.join(parent, name)
        type = if index == length(components) - 1, do: :regular, else: :directory

        case File.lstat(path) do
          {:ok, %File.Stat{type: ^type}} -> {:cont, {:ok, path}}
          _ -> {:halt, integrity(:asset_path)}
        end
      end)
    else
      _ -> integrity(:asset_path)
    end
  end

  defp digest(bytes), do: Base.encode16(:crypto.hash(:sha256, bytes), case: :lower)

  defp read_regular(path, limit, kind) do
    case File.lstat(path) do
      {:ok, %File.Stat{type: :regular, size: size} = stat} when size > 0 and size <= limit ->
        read_bytes(path, size, stat, kind)

      {:error, :enoent} ->
        {:error, Error.new(:artifact_missing, :artifact, :never, %{part: kind})}

      {:ok, %File.Stat{type: :regular}} ->
        integrity({kind, :size})

      {:ok, _} ->
        integrity({kind, :type})

      {:error, _} ->
        integrity({kind, :unavailable})
    end
  end

  defp read_bytes(path, size, stat, kind) do
    case File.open(path, [:read, :binary], &IO.binread(&1, size + 1)) do
      {:ok, bytes} when is_binary(bytes) and byte_size(bytes) == size ->
        {:ok, bytes, stat}

      _ ->
        integrity({kind, :read})
    end
  end

  # Verify helper existence, size and executable mode on each check, while
  # caching the full-file SHA-256 digest against the file's stat fingerprint.
  defp verify_helper(path, size, hash) do
    case File.lstat(path, time: :posix) do
      {:ok, %File.Stat{type: :regular, size: ^size} = stat} when size in 1..@max_bytes ->
        if executable_mode?(stat) do
          verify_digest(path, size, hash, {stat.size, stat.mtime, stat.ctime, stat.inode})
        else
          integrity(:helper_mode)
        end

      {:error, :enoent} ->
        {:error, Error.new(:artifact_missing, :artifact, :never, %{part: :helper})}

      {:ok, %File.Stat{type: :regular}} ->
        integrity(:helper_size)

      {:ok, _} ->
        integrity({:helper, :type})

      _ ->
        integrity({:helper, :unavailable})
    end
  end

  defp verify_digest(path, size, hash, fingerprint) do
    key = {__MODULE__, :digest, path}

    case :persistent_term.get(key, nil) do
      {^fingerprint, ^hash} ->
        :ok

      _ ->
        case File.open(
               path,
               [:read, :binary, :raw],
               &digest_file(&1, size, :crypto.hash_init(:sha256))
             ) do
          {:ok, ^hash} ->
            :persistent_term.put(key, {fingerprint, hash})
            :ok

          {:ok, :invalid} ->
            integrity({:helper, :read})

          {:ok, _} ->
            integrity(:helper_digest)

          _ ->
            integrity({:helper, :unavailable})
        end
    end
  end

  defp digest_file(file, left, context) do
    case :file.read(file, min(262_144, left + 1)) do
      :eof when left == 0 ->
        Base.encode16(:crypto.hash_final(context), case: :lower)

      {:ok, chunk} when byte_size(chunk) > 0 and byte_size(chunk) <= left ->
        digest_file(file, left - byte_size(chunk), :crypto.hash_update(context, chunk))

      _ ->
        :invalid
    end
  end

  defp executable_mode?(stat) do
    match?({:win32, _}, :os.type()) or :erlang.band(stat.mode, 0o100) != 0
  end

  def integrity(reason),
    do: {:error, Error.new(:artifact_integrity, :artifact, :never, %{reason: reason})}
end
