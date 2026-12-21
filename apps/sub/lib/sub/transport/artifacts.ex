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

  # No path supplied by an anchor or a public call can select an installation.
  def binding_for(namespace, access) do
    entries = Application.get_env(:sub, :independent_namespaces, [])

    with true <- is_list(entries) and length(entries) in 1..256,
         true <- Enum.all?(entries, &valid_entry?/1),
         true <- Enum.uniq_by(entries, & &1.id) == entries,
         true <- Enum.uniq_by(entries, &path_key(&1.path)) == entries,
         %{} = entry <- Enum.find(entries, &(&1.id == namespace)),
         true <- entry.mode == :current or access == :recover do
      {:ok, entry}
    else
      _ -> integrity(:namespace_binding)
    end
  rescue
    _ -> integrity(:namespace_binding)
  end

  defp path_key(path) do
    if match?({:win32, _}, :os.type()), do: String.downcase(path), else: path
  end

  defp valid_entry?(
         %{
           id: <<_::128>> = id,
           path: path,
           priv: priv,
           package_version: version,
           sha256: hash,
           mode: mode
         } = entry
       ) do
    mode in [:current, :retained] and is_binary(hash) and Regex.match?(~r/\A[0-9a-f]{64}\z/, hash) and
      is_binary(version) and Regex.match?(~r/\A[0-9A-Za-z.+-]{1,64}\z/, version) and
      absolute?(path) and absolute?(priv) and
      Path.basename(path) == Base.encode16(id, case: :lower) and
      (mode == :retained or
         (priv == Path.expand(to_string(:code.priv_dir(:sub))) and
            version == to_string(Application.spec(:sub, :vsn)))) and
      (not Map.has_key?(entry, :audit_dir) or
         (absolute?(entry.audit_dir) and
            not String.starts_with?(path_key(entry.audit_dir) <> "/", path_key(path) <> "/")))
  end

  defp valid_entry?(_), do: false

  defp absolute?(s),
    do:
      is_binary(s) and not String.contains?(s, <<0>>) and Path.type(s) == :absolute and
        Path.expand(s) == s

  def for_namespace(namespace, access \\ :recover) do
    with {:ok, entry} <- binding_for(namespace, access),
         {:ok, selected} <- verified_executable(entry.priv, entry.package_version) do
      if selected.sha256 == entry.sha256 do
        {:ok, Map.put(selected, :binding, entry)}
      else
        integrity(:namespace_binding)
      end
    end
  end

  defp verified_executable(priv),
    do: verified_executable(to_string(priv), to_string(Application.spec(:sub, :vsn)))

  defp verified_executable(dir, version) do
    with {:ok, target} <- target(),
         {:ok, raw, _} <-
           read_regular(Path.join(dir, "installed-native.json"), @max_manifest, :manifest),
         {:ok, manifest} <- decode_manifest(raw),
         {:ok, name, size, hash} <- validate_manifest(manifest, target, version),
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

  defp validate_manifest(manifest, target, version) do
    windows = target == "x86_64-pc-windows-msvc"
    suffix = if windows, do: ".exe", else: ""
    provenances = if windows, do: ["source", "source-development-signed"], else: ["source"]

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

  # Keep the trust boundary per attempt. A full helper can be 64 MiB.
  defp verify_helper(path, size, hash) do
    case File.lstat(path) do
      {:ok, %File.Stat{type: :regular, size: ^size} = stat} when size in 1..@max_bytes ->
        if executable_mode?(stat) do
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

  defp integrity(reason),
    do: {:error, Error.new(:artifact_integrity, :artifact, :never, %{reason: reason})}

  def direct(controller, deadline) do
    with {:ok, _} <- budget(controller, deadline),
         {:ok, path} <- executable(),
         {:ok, id} <- identity(controller, deadline, path),
         {:ok, _} <- budget(controller, deadline) do
      {:ok, path, id}
    end
  end

  def vm_identity(controller),
    do: identity(controller, System.monotonic_time(:millisecond) + 5000, nil)

  defp budget(controller, deadline) do
    if is_pid(controller) and not Process.alive?(controller), do: exit(:shutdown)
    left = deadline - System.monotonic_time(:millisecond)
    if left > 0, do: {:ok, left}, else: {:error, Error.new(:timeout, :transport, :reconcile)}
  end

  defp identity(controller, deadline, selected) do
    key = {__MODULE__, :vm_identity, System.pid()}

    case :persistent_term.get(key, nil) do
      nil ->
        with {:ok, path} <- if(selected, do: {:ok, selected}, else: executable()),
             {:ok, timeout} <- budget(controller, deadline),
             {:ok, id} <- probe_identity(path, timeout, controller),
             {:ok, _} <- budget(controller, deadline) do
          :persistent_term.put(key, id)
          {:ok, id}
        end

      id ->
        {:ok, id}
    end
  end

  defp probe_identity(path, timeout, controller) do
    :telemetry.execute([:sub, :vm_identity, :probe], %{count: 1}, %{})

    with {:ok, raw} <-
           Sub.NativeCommand.run(path, ["vm-identity", System.pid()], timeout,
             controller: controller,
             max_bytes: 132
           ),
         id = String.trim(raw),
         true <- valid_identity?(id) do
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

  defp valid_identity?(id) do
    case :os.type() do
      {:win32, _} -> Regex.match?(~r/\A[0-9]{1,20}\z/, id)
      _ -> Regex.match?(~r/\A[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}:[0-9]{1,20}\z/, id)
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
