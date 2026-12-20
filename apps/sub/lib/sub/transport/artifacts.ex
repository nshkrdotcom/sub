defmodule Sub.Transport.Artifacts do
  @moduledoc false
  alias Sub.Contract.Error
  @max_manifest 8192
  @max_bytes 64 * 1024 * 1024

  def target do
    arch = :erlang.system_info(:system_architecture) |> List.to_string()

    case {:os.type(), arch, :erlang.system_info(:wordsize)} do
      {{:win32, _}, a, 8} ->
        if String.contains?(a, ["x86_64", "amd64"]),
          do: {:ok, "x86_64-pc-windows-msvc"},
          else: unsupported()

      {{:unix, :linux}, a, 8} ->
        if String.starts_with?(a, "x86_64") and not String.contains?(a, "musl"),
          do: {:ok, "x86_64-unknown-linux-gnu"},
          else: unsupported()

      _ ->
        unsupported()
    end
  end

  defp unsupported, do: {:error, Error.new(:unsupported_platform, :artifact)}

  def executable do
    with {:ok, %{path: path}} <- verified(), do: {:ok, path}
  end

  # Return the selected path and its digest from the same bounded verification.
  def verified do
    started = System.monotonic_time()
    result = verified_executable(:code.priv_dir(:sub))

    outcome =
      case result do
        {:ok, _} -> :ok
        {:error, %Error{code: code}} -> code
      end

    target_name =
      case target() do
        {:ok, name} -> name
        _ -> :unsupported
      end

    :telemetry.execute(
      [:sub, :artifact, :verify],
      %{duration: System.monotonic_time() - started},
      %{target: target_name, outcome: outcome}
    )

    result
  end

  # Only installation configuration can select a second build. The anchor
  # supplies no executable path. Both builds use this exact contract.
  def for_namespace(<<_::128>> = namespace) do
    case Application.get_env(:sub, :independent_build) do
      nil ->
        verified()

      %{namespaces: ids, priv: dir, sha256: hash, protocol: {1, 0}, generation: 2, record: 3}
      when is_list(ids) and is_binary(dir) and is_binary(hash) ->
        if namespace in ids do
          with :absolute <- Path.type(dir),
               {:ok, %{sha256: ^hash}} = result <- verified_executable(dir) do
            result
          else
            {:error, _} = error -> error
            _ -> integrity(:namespace_binding)
          end
        else
          verified()
        end

      _ ->
        integrity(:namespace_binding)
    end
  end

  defp verified_executable(priv) when is_list(priv), do: verified_executable(List.to_string(priv))

  defp verified_executable(dir) when is_binary(dir) do
    with {:ok, target} <- target(),
         {:ok, raw, _} <-
           read_regular(Path.join(dir, "installed-native.json"), @max_manifest, :manifest),
         {:ok, manifest} <- decode_manifest(raw),
         {:ok, name, size, hash} <- validate_manifest(manifest, target),
         path = Path.join([dir, "native", name]),
         {:ok, binary, stat} <- read_regular(path, @max_bytes, :helper),
         :ok <- verify_helper(binary, stat, size, hash) do
      {:ok, %{path: path, sha256: hash}}
    else
      {:error, %Error{} = error} -> {:error, error}
      _ -> integrity(:helper_identity)
    end
  end

  defp verified_executable(_), do: integrity(:installation)

  defp decode_manifest(raw) do
    case JSON.decode(raw) do
      {:ok, manifest} when is_map(manifest) -> {:ok, manifest}
      _ -> integrity(:manifest_json)
    end
  end

  defp validate_manifest(manifest, target) do
    windows = target == "x86_64-pc-windows-msvc"
    suffix = if windows, do: ".exe", else: ""
    provenances = if windows, do: ["source", "source-development-signed"], else: ["source"]
    version = to_string(Application.spec(:sub, :vsn))

    with %{
           "schema" => 1,
           "target" => ^target,
           "name" => name,
           "size" => size,
           "sha256" => hash,
           "protocol_major" => 1,
           "package_version" => ^version,
           "provenance" => provenance
         }
         when map_size(manifest) == 8 <- manifest,
         true <- provenance in provenances,
         true <- Regex.match?(~r/\A[0-9A-Za-z.+-]{1,64}\z/, version),
         true <- is_binary(hash) and Regex.match?(~r/\A[0-9a-f]{64}\z/, hash),
         true <- is_integer(size) and size in 1..@max_bytes,
         true <- name == "subd-#{version}-#{target}-#{hash}#{suffix}" do
      {:ok, name, size, hash}
    else
      _ -> integrity(:manifest_identity)
    end
  end

  defp read_regular(path, limit, kind) do
    case File.lstat(path) do
      {:ok, %File.Stat{type: :regular, size: size} = stat} when size > 0 and size <= limit ->
        case File.open(path, [:read, :binary], &IO.binread(&1, size + 1)) do
          {:ok, bytes} when is_binary(bytes) and byte_size(bytes) == size ->
            {:ok, bytes, stat}

          _ ->
            integrity({kind, :read})
        end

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

  defp verify_helper(binary, stat, size, hash) do
    cond do
      byte_size(binary) != size ->
        integrity(:helper_size)

      not executable_mode?(stat) ->
        integrity(:helper_mode)

      Base.encode16(:crypto.hash(:sha256, binary), case: :lower) != hash ->
        integrity(:helper_digest)

      true ->
        :ok
    end
  end

  defp executable_mode?(stat) do
    match?({:win32, _}, :os.type()) or :erlang.band(stat.mode, 0o100) != 0
  end

  defp integrity(reason),
    do: {:error, Error.new(:artifact_integrity, :artifact, :never, %{reason: reason})}

  def vm_identity(controller) do
    with {:ok, path} <- executable(),
         {:ok, raw} <-
           Sub.NativeCommand.run(path, ["vm-identity", System.pid()], 5000,
             controller: controller
           ),
         id = String.trim(raw),
         true <- byte_size(id) in 1..128 do
      {:ok, id}
    else
      {:error, %Error{} = error} ->
        {:error, error}

      {:error, %{reason: reason} = detail} when is_atom(reason) ->
        {:error,
         Error.new(:unsupported_capability, :bootstrap, :never, %{
           reason: :vm_identity_unavailable,
           probe: detail
         })}

      _ ->
        {:error,
         Error.new(:unsupported_capability, :bootstrap, :never, %{
           reason: :vm_identity_unavailable
         })}
    end
  end

  def probe do
    with {:ok, path} <- executable(),
         {:ok, raw} <- command(path, ["probe"]),
         {:ok, data} <- JSON.decode(raw) do
      {:ok, data}
    else
      {:error, %Error{} = error} ->
        {:error, error}

      {:error, %{reason: reason} = detail} when is_atom(reason) ->
        {:error, Error.new(:artifact_integrity, :probe, :never, detail)}

      _ ->
        {:error, Error.new(:artifact_integrity, :probe)}
    end
  end

  defp command(path, args, timeout \\ 5000),
    do: Sub.NativeCommand.run(path, args, timeout)
end
