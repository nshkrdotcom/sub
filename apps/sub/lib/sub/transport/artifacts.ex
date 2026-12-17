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

  # A native record supplies only a build selector. The deployment owns the
  # trusted allowlist, including the absolute path and independently pinned
  # digest. Never discover executable paths by walking recovery storage.
  def retained_executable(pin, timeout) do
    retained_executable(pin, Application.get_env(:sub, :retained_native_helpers, []), timeout)
  end

  def retained_executable(pin, descriptors, timeout)
      when is_list(descriptors) and length(descriptors) <= 128 and is_integer(timeout) and
             timeout > 0 do
    deadline = System.monotonic_time(:millisecond) + timeout

    with {:ok, target} <- target(),
         true <- valid_pin?(pin, target),
         [descriptor] <- Enum.filter(descriptors, &matches_pin?(&1, pin)),
         path when is_binary(path) <- descriptor["path"],
         true <- Path.type(path) == :absolute,
         {:ok, %File.Stat{type: :regular, size: size}} <- File.lstat(path),
         true <- size == pin["size"],
         {:ok, binary} <- File.read(path),
         true <- byte_size(binary) == size,
         true <- Base.encode16(:crypto.hash(:sha256, binary), case: :lower) == pin["sha256"],
         remaining when remaining > 0 <- deadline - System.monotonic_time(:millisecond),
         {:ok, raw} <- command(path, ["version"], min(remaining, 5000)),
         true <- String.trim(raw) == "subd #{pin["version"]} protocol 1.0" do
      {:ok, path}
    else
      [] ->
        {:error, Error.new(:artifact_missing, :artifact, :never, %{reason: :retained_helper})}

      {:error, :enoent} ->
        {:error, Error.new(:artifact_missing, :artifact, :never, %{reason: :retained_helper})}

      {:error, %Error{} = error} ->
        {:error, error}

      {:error, reason} when reason in [:probe_failed, :probe_timeout] ->
        {:error, Error.new(:artifact_integrity, :artifact, :never, %{reason: reason})}

      _ ->
        {:error, Error.new(:artifact_integrity, :artifact, :never, %{reason: :retained_helper})}
    end
  end

  def retained_executable(_, _, _),
    do: {:error, Error.new(:artifact_integrity, :artifact, :never, %{reason: :retained_helper})}

  defp matches_pin?(descriptor, pin) when is_map(descriptor),
    do: Map.delete(descriptor, "path") === pin

  defp matches_pin?(_, _), do: false

  defp valid_pin?(
         %{
           "version" => version,
           "target" => pin_target,
           "sha256" => hash,
           "size" => size,
           "wire_major" => 1,
           "wire_minor" => 0
         } = pin,
         target
       )
       when pin_target == target and map_size(pin) == 6 and is_binary(version) and
              byte_size(version) >= 1 and byte_size(version) <= 64 and
              is_binary(hash) and byte_size(hash) == 64 and is_integer(size) and
              size >= 1 and size <= 64 * 1024 * 1024 do
    Regex.match?(~r/\A[A-Za-z0-9.+-]+\z/, version) and Regex.match?(~r/\A[0-9a-f]{64}\z/, hash)
  end

  defp valid_pin?(_, _), do: false

  def vm_identity do
    with {:ok, path} <- executable(),
         {:ok, raw} <- command(path, ["vm-identity", System.pid()]),
         id = String.trim(raw),
         true <- byte_size(id) in 1..128 do
      {:ok, id}
    else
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
      {:error, %Error{} = error} -> {:error, error}
      _ -> {:error, Error.new(:artifact_integrity, :probe)}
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

  defp command(path, args, timeout \\ 5000) do
    port =
      Port.open({:spawn_executable, String.to_charlist(path)}, [
        :binary,
        :exit_status,
        :use_stdio,
        :hide,
        env: helper_env(),
        args: args
      ])

    try do
      read_port(port, <<>>, System.monotonic_time(:millisecond) + timeout)
    after
      if Port.info(port), do: Port.close(port)
    end
  rescue
    _ -> {:error, :probe_failed}
  end

  defp read_port(port, acc, deadline) do
    receive do
      {^port, {:data, data}} when byte_size(acc) + byte_size(data) <= 16_384 ->
        read_port(port, acc <> data, deadline)

      {^port, {:exit_status, 0}} ->
        {:ok, acc}

      {^port, _} ->
        {:error, :probe_failed}
    after
      max(deadline - System.monotonic_time(:millisecond), 0) -> {:error, :probe_timeout}
    end
  end
end
