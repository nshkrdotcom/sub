defmodule SubCore.Channel do
  @moduledoc """
  Endpoint-local correlation for a single linked or Independent session. Keep the returned
  state in the process that bound the handle. Each lane holds one ticket
  through completion. A DOWN prompts validation on this same binding.
  Retirement returns all unresolved tags for reconciliation by the authority.
  """
  use Boundary, top_level?: true, type: :strict, deps: [], exports: []
  @enforce_keys [:owner, :ref]
  defstruct [:owner, :ref, :provider, pending: %{}]

  def containment, do: if(match?({:win32, _}, :os.type()), do: :strong, else: :group)

  def environment(profile) do
    env = Map.get(profile, :env, %{})

    case System.get_env("SystemRoot") do
      nil -> env
      root -> Map.put(env, "SystemRoot", root)
    end
  end

  def bind(handle, provider) do
    with {:ok, ref} <- provider.bind(handle),
         do: {:ok, %__MODULE__{owner: self(), ref: ref, provider: provider}}
  end

  def submit(binding, command, at, trace \\ nil)

  def submit(%__MODULE__{owner: owner, ref: ref, pending: pending} = state, command, at, trace)
      when owner == self() and not is_nil(ref) do
    lane = lane(command)

    cond do
      lane == :unsupported ->
        {:error, :unsupported}

      busy?(pending, lane) ->
        {:error, :busy}

      true ->
        case state.provider.submit(ref, command, deadline: at, trace: trace) do
          {:ok, ticket} ->
            {:ok, %{state | pending: Map.put(pending, lane, {ticket, tag(command)})}}

          {:error, %{code: :stale_attachment}} ->
            lost(state)

          {:error, reason} ->
            {:error, reason}
        end
    end
  end

  def submit(%__MODULE__{}, _, _, _), do: {:error, :unavailable}

  defp busy?(pending, lane) do
    (lane == :disconnect and map_size(pending) != 0) or
      Map.has_key?(pending, :disconnect) or Map.has_key?(pending, lane)
  end

  def receive_reply(
        %__MODULE__{owner: owner, pending: pending} = state,
        {:sub_reply, ticket, result}
      )
      when owner == self() do
    case Enum.find(pending, fn {_, {expected, _}} -> expected === ticket end) do
      nil ->
        :unmatched

      _
      when is_tuple(result) and tuple_size(result) == 2 and elem(result, 0) == :error and
             elem(result, 1).code == :stale_attachment ->
        lost(state)

      {lane, {_, tag}} ->
        {:ok, tag, result, %{state | pending: Map.delete(pending, lane)}}
    end
  end

  def receive_reply(%__MODULE__{}, _), do: :unmatched

  def unbind(%__MODULE__{owner: owner, ref: ref, provider: provider}) when owner == self() do
    if ref, do: provider.unbind(ref)
    :ok
  end

  def unbind(%__MODULE__{}), do: {:error, :unavailable}

  def handle_down(%__MODULE__{owner: owner, ref: ref} = state, {:DOWN, monitor, :process, pid, _})
      when owner == self() and is_tuple(ref) and elem(ref, 1) == pid and
             elem(ref, tuple_size(ref) - 1) == {owner, monitor},
      do: lost(state)

  def handle_down(_, _), do: :unmatched

  defp lost(state) do
    unbind(state)

    {:lost, Map.new(state.pending, fn {k, {_, tag}} -> {k, tag} end),
     %{state | ref: nil, pending: %{}}}
  end

  defp tag({:write, bytes, opts}),
    do: {:write, opts[:op_id], opts[:expected_offset], byte_size(bytes)}

  defp tag({:start, _}), do: :start
  defp tag(command), do: command

  defp lane({:start, _}), do: :start
  defp lane({:renew, _}), do: :renew
  defp lane({:read, channel, _, _}) when channel in [:stdout, :stderr], do: channel
  defp lane({:ack, channel, _}) when channel in [:stdout, :stderr], do: channel
  defp lane({:write, _, _}), do: :stdin
  defp lane({op, _}) when op in [:write_status, :await_write], do: :receipt
  defp lane({:wait, scope}) when scope in [:root, :final], do: scope
  defp lane({:ack_monitor, _, _}), do: :event
  defp lane({:demonitor, _}), do: :subscription

  defp lane(:disconnect_independent), do: :disconnect
  defp lane(op) when op in [:interrupt, :cancel, :kill], do: :control

  defp lane(op)
       when op in [:monitor, :status, :reconcile_start, :close_stdin, :forget],
       do: op

  defp lane(_), do: :unsupported
end
