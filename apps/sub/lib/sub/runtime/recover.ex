defmodule Sub.Runtime.Recover do
  import Kernel, except: [inspect: 1, inspect: 2]
  @moduledoc false
  alias Sub.Contract.{Error, Handle, RecoveryReport}
  alias Sub.{Core, Transport}

  def launch(state_dir, id, timeout) do
    with {:ok, entry} <-
           Transport.admin("launch", %{state_dir: state_dir, session_id: hex(id)}, timeout),
         {:ok, handle, secret} <- identity(entry) do
      {:ok, handle, secret}
    end
  end

  def inspect(dir, id \\ nil, timeout \\ 5000)

  def inspect(dir, id, timeout) when is_binary(dir) do
    args = %{state_dir: dir}
    args = if id, do: Map.put(args, :session_id, hex(id)), else: args
    Transport.admin("inspect", args, timeout)
  end

  def inspect(_, _, _),
    do:
      {:error,
       Error.new(:invalid_spec, :recover, :never, %{field: :state_dir, reason: :required})}

  def identity(e) do
    with {:ok, <<_::128>> = namespace} <- decode(e["namespace_id"]),
         {:ok, <<_::128>> = id} <- decode(e["session_id"]),
         {:ok, <<_::128>> = incarnation} <- decode(e["incarnation"]),
         {:ok, <<_::256>> = secret} <- decode(e["secret"]) do
      {:ok, %Handle{namespace: namespace, id: id, incarnation: incarnation}, secret}
    else
      _ -> {:error, Error.new(:outcome_unknown, :recover, :reconcile)}
    end
  end

  def report(dir, timeout) do
    with {:ok, m} <- inspect(dir, nil, timeout), {:ok, ns} <- decode(m["namespace_id"]) do
      {:ok, %RecoveryReport{namespace: ns, entries: Enum.map(m["entries"], &Core.classify/1)}}
    end
  end

  def forget(h, dir, timeout) do
    case Transport.admin(
           "forget",
           %{state_dir: dir, session_id: hex(h.id), incarnation: hex(h.incarnation)},
           timeout
         ) do
      {:ok, _} -> :ok
      e -> e
    end
  end

  defp decode(nil), do: :error
  defp decode(s), do: Base.decode16(s, case: :lower)
  defp hex(b), do: Base.encode16(b, case: :lower)
end
