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

  # Recovery is bound to the original helper, not the currently installed
  # build. Retained manifests are created only by the verified installer.
  def recovery_executable(hash) do
    with true <- is_binary(hash) and Regex.match?(~r/\A[0-9a-f]{64}\z/, hash),
         {:ok, current} <- executable(),
         {:ok, binary} <- File.read(current) do
      if Base.encode16(:crypto.hash(:sha256, binary), case: :lower) == hash do
        {:ok, current}
      else
        retained_executable(hash)
      end
    else
      {:error, %Error{} = error} -> {:error, error}
      _ -> {:error, Error.new(:artifact_integrity, :recover)}
    end
  end

  defp retained_executable(hash) do
    with {:ok, target} <- target(),
         priv when is_list(priv) <- :code.priv_dir(:sub),
         dir = Path.join(List.to_string(priv), "native"),
         manifest = Path.join(dir, "verified-#{hash}.json"),
         {:ok, %File.Stat{type: :regular, size: manifest_size}} <- File.lstat(manifest),
         true <- manifest_size in 1..8192,
         {:ok, raw} <- File.read(manifest),
         {:ok,
          %{
            "target" => ^target,
            "name" => name,
            "size" => size,
            "sha256" => ^hash,
            "protocol_major" => 1,
            "package_version" => version,
            "provenance" => provenance
          }} <- JSON.decode(raw),
         true <- is_binary(version) and Regex.match?(~r/\A[0-9A-Za-z.+-]{1,64}\z/, version),
         windows = match?({:win32, _}, :os.type()),
         expected = if(windows, do: "source-development-signed", else: "source"),
         true <- provenance == expected,
         suffix = if(windows, do: ".exe", else: ""),
         true <- name == "subd-#{version}-#{target}-#{hash}#{suffix}",
         true <- is_integer(size) and size in 1..(64 * 1024 * 1024),
         path = Path.join(dir, name),
         {:ok, %File.Stat{type: :regular, size: ^size}} <- File.lstat(path),
         {:ok, binary} <- File.read(path),
         true <- byte_size(binary) == size,
         true <- Base.encode16(:crypto.hash(:sha256, binary), case: :lower) == hash do
      {:ok, path}
    else
      {:error, :enoent} -> {:error, Error.new(:artifact_missing, :recover)}
      {:error, %Error{} = error} -> {:error, error}
      _ -> {:error, Error.new(:artifact_integrity, :recover)}
    end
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
