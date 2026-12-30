defmodule SubCore.Host.Artifact do
  @moduledoc false
  alias SubCore.Contract.Error
  @max_manifest 8192
  @max_bytes 64 * 1024 * 1024

  def installed(app, product) do
    started = System.monotonic_time()

    result =
      verify(to_string(:code.priv_dir(app)), to_string(Application.spec(app, :vsn)), product)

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

  def target({:win32, _}, arch, 8),
    do:
      if(String.contains?(arch, ["x86_64", "amd64"]),
        do: {:ok, "x86_64-pc-windows-msvc"},
        else: {:error, "unsupported Windows architecture"}
      )

  def target({:unix, :linux}, arch, 8),
    do:
      if(String.starts_with?(arch, "x86_64") and not String.contains?(arch, "musl"),
        do: {:ok, "x86_64-unknown-linux-gnu"},
        else: {:error, "unsupported Linux architecture or ABI"}
      )

  def target(_, _, _),
    do: {:error, "native source build supports x86-64 Linux GNU and Windows MSVC"}

  def manifest_name(product) when product in ["subd", "subd_ind"], do: "installed-#{product}.json"
  def manifest_name(_), do: "installed-native.json"

  defp unsupported, do: {:error, Error.new(:unsupported_platform, :artifact)}

  def verify(dir, version, product) do
    with {:ok, target} <- target(),
         {:ok, raw, _} <-
           read_regular(Path.join(dir, manifest_name(product)), @max_manifest, :manifest),
         {:ok, manifest} <- decode_manifest(raw),
         {:ok, name, size, hash} <- validate_manifest(manifest, target, version, product),
         path = Path.join([dir, "native", name]),
         :ok <- verify_helper(path, size, hash) do
      {:ok, %{path: path, sha256: hash}}
    end
  end

  defp decode_manifest(raw) do
    case JSON.decode(raw) do
      {:ok, manifest} when is_map(manifest) -> {:ok, manifest}
      _ -> integrity(:manifest_json)
    end
  end

  defp validate_manifest(manifest, target, version, product) do
    windows = target == "x86_64-pc-windows-msvc"
    suffix = if windows, do: ".exe", else: ""
    provenances = if windows, do: ["source", "source-development-signed"], else: ["source"]

    with %{
           "schema" => 1,
           "product" => ^product,
           "target" => ^target,
           "name" => name,
           "size" => size,
           "sha256" => hash,
           "protocol_major" => 2,
           "package_version" => ^version,
           "provenance" => provenance
         }
         when map_size(manifest) == 9 <- manifest,
         true <- provenance in provenances,
         true <- Regex.match?(~r/\A[0-9A-Za-z.+-]{1,64}\z/, version),
         true <- is_binary(hash) and Regex.match?(~r/\A[0-9a-f]{64}\z/, hash),
         true <- is_integer(size) and size in 1..@max_bytes,
         true <- name == "#{product}-#{version}-#{target}-#{hash}#{suffix}" do
      {:ok, name, size, hash}
    else
      _ -> integrity(:manifest_identity)
    end
  end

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

  # Keep the trust boundary per attempt. A full helper can be 64 MiB.
  defp verify_helper(path, size, hash) do
    case File.lstat(path) do
      {:ok, %File.Stat{type: :regular, size: ^size} = stat} when size in 1..@max_bytes ->
        if executable_mode?(stat) do
          verify_digest(path, size, hash)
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

  defp verify_digest(path, size, hash) do
    case File.open(
           path,
           [:read, :binary, :raw],
           &digest_file(&1, size, :crypto.hash_init(:sha256))
         ) do
      {:ok, ^hash} -> :ok
      {:ok, :invalid} -> integrity({:helper, :read})
      {:ok, _} -> integrity(:helper_digest)
      _ -> integrity({:helper, :unavailable})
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
