defmodule SubCore.Channel do
  @moduledoc "Supplied-evidence channel policy; product shells own provider calls and caller identity."
  @enforce_keys [:owner, :ref]
  defstruct [:owner, :ref, :provider, pending: %{}]
  def containment({:win32, _}), do: :strong
  def containment(_), do: :group
  def environment(profile, nil), do: Map.get(profile, :env, %{})
  def environment(profile, root), do: Map.put(Map.get(profile, :env, %{}), "SystemRoot", root)
  def new(owner, ref, provider), do: %__MODULE__{owner: owner, ref: ref, provider: provider}
  def owned?(%__MODULE__{owner: owner}, owner), do: true
  def owned?(_, _), do: false

  def prepare(%__MODULE__{owner: owner, ref: ref, pending: pending}, command, owner)
      when not is_nil(ref) do
    lane = lane(command)

    cond do
      lane == :unsupported -> {:error, :unsupported}
      busy?(pending, lane) -> {:error, :busy}
      true -> {:ok, lane, tag(command)}
    end
  end

  def prepare(_, _, _), do: {:error, :unavailable}

  def submitted(state, lane, tag, ticket),
    do: %{state | pending: Map.put(state.pending, lane, {ticket, tag})}

  def receive_reply(
        %__MODULE__{owner: owner, pending: pending} = state,
        {:sub_reply, ticket, result},
        owner
      ) do
    case Enum.find(pending, fn {_, {expected, _}} -> expected === ticket end) do
      nil ->
        :unmatched

      {_, _}
      when is_tuple(result) and tuple_size(result) == 2 and elem(result, 0) == :error and
             elem(result, 1).code == :stale_attachment ->
        lost(state)

      {lane, {_, tag}} ->
        {:ok, tag, result, %{state | pending: Map.delete(pending, lane)}}
    end
  end

  def receive_reply(_, _, _), do: :unmatched

  def handle_down(
        %__MODULE__{owner: owner, ref: ref} = state,
        {:DOWN, monitor, :process, pid, _},
        owner
      )
      when is_tuple(ref) and tuple_size(ref) >= 2 and elem(ref, 1) == pid and
             elem(ref, tuple_size(ref) - 1) == {owner, monitor},
      do: lost(state)

  def handle_down(_, _, _), do: :unmatched

  def lost(state),
    do:
      {:lost, Map.new(state.pending, fn {k, {_, tag}} -> {k, tag} end),
       %{state | ref: nil, pending: %{}}}

  defp busy?(pending, lane) do
    (lane == :disconnect and map_size(pending) != 0) or
      Map.has_key?(pending, :disconnect) or Map.has_key?(pending, lane)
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
