defmodule Sub.Transport.Artifacts do
  @moduledoc false
  alias SubCore.Contract.Error
  alias SubCore.Artifact
  defdelegate target(), to: Artifact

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

  defp verified_executable(priv),
    do: verified_executable(to_string(priv), to_string(Application.spec(:sub, :vsn)))

  defp verified_executable(dir, version), do: Artifact.verify(dir, version, "subd")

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
           SubCore.NativeCommand.run(path, ["vm-identity", System.pid()], timeout,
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
    do: SubCore.NativeCommand.run(path, args, timeout)
end
