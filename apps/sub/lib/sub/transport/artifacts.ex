defmodule Sub.Transport.Artifacts do
  @moduledoc false
  alias Sub.Contract.Error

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
    started = System.monotonic_time()
    result = verified_executable()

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

  defp verified_executable do
    with {:ok, target} <- target(),
         priv when is_list(priv) <- :code.priv_dir(:sub),
         dir = List.to_string(priv),
         {:ok, raw} <- File.read(Path.join(dir, "installed-native.json")),
         {:ok,
          %{
            "target" => ^target,
            "name" => name,
            "size" => size,
            "sha256" => hash,
            "protocol_major" => 1
          }} <- JSON.decode(raw),
         true <-
           is_binary(name) and name == Path.basename(name) and String.starts_with?(name, "subd-"),
         true <- is_integer(size) and size in 1..(64 * 1024 * 1024),
         true <- is_binary(hash) and Regex.match?(~r/\A[0-9a-f]{64}\z/, hash),
         path = Path.join([dir, "native", name]),
         {:ok, %File.Stat{type: :regular, size: ^size}} <- File.lstat(path),
         {:ok, binary} <- File.read(path),
         true <- byte_size(binary) == size,
         true <- Base.encode16(:crypto.hash(:sha256, binary), case: :lower) == hash do
      {:ok, path}
    else
      {:error, %Error{} = error} -> {:error, error}
      {:error, :enoent} -> {:error, Error.new(:artifact_missing, :artifact)}
      _ -> {:error, Error.new(:artifact_integrity, :artifact)}
    end
  end

  def vm_identity do
    with {:ok, path} <- executable(),
         {:ok, raw} <- command(path, ["vm-identity", System.pid()]),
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

  # This policy is for the native helper, not the child's environment. Only
  # configured identities may be selected by a spawn request.
  def helper_env do
    policy =
      case Application.get_env(:sub, :unix_credentials, []) do
        entries when is_list(entries) ->
          Enum.flat_map(entries, fn
            {:unix, %{uid: uid, gid: gid}, groups}
            when is_integer(uid) and is_integer(gid) and is_list(groups) ->
              [%{uid: uid, gid: gid, groups: groups}]

            _ ->
              []
          end)

        _ ->
          []
      end

    windows_policy =
      case Application.get_env(:sub, :windows_credentials, []) do
        entries when is_list(entries) ->
          Enum.flat_map(entries, fn
            {:windows, %{pid: pid, creation_time: created, sid: sid} = identity}
            when map_size(identity) == 3 and is_integer(pid) and is_binary(created) and
                   is_binary(sid) ->
              [identity]

            _ ->
              []
          end)

        _ ->
          []
      end

    [
      {~c"SUB_UNIX_CREDENTIAL_POLICY", encode_policy(policy)},
      {~c"SUB_WINDOWS_CREDENTIAL_POLICY", encode_policy(windows_policy)}
    ]
  rescue
    _ -> [{~c"SUB_UNIX_CREDENTIAL_POLICY", ~c"[]"}, {~c"SUB_WINDOWS_CREDENTIAL_POLICY", ~c"[]"}]
  end

  defp encode_policy(policy) do
    encoded = JSON.encode!(policy)
    String.to_charlist(if(byte_size(encoded) <= 16_384, do: encoded, else: "[]"))
  end

  defp command(path, args, timeout \\ 5000),
    do: Sub.NativeCommand.run(path, args, timeout, env: helper_env())
end
