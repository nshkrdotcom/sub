defmodule SubCore.CommandObservation do
  @moduledoc false
  # Policy only. Caller settlement and physical command retirement are two
  # separate transitions. Root exit, stdout EOF and original Port DOWN are
  # individually necessary; none substitutes for another.
  def new(kind, deadline, limit) when kind in [:native, :external] do
    %{kind: kind, deadline: deadline, limit: limit, bytes: <<>>, received?: false,
      receipt?: false, receipt_pending?: false, eof?: false, exit: nil, down?: false,
      reported?: false, closing?: false, retired?: false}
  end

  def step(state, event, now) do
    {state, actions} =
      if not state.reported? and now >= state.deadline,
        do: reply(state, error(state, :probe_timeout), []),
        else: {state, []}

    {state, actions} = event(state, event, actions)
    finish(state, actions)
  end

  defp event(state, {:data, chunk}, actions) do
    newline? = :binary.match(chunk, "\n") != :nomatch
    state = %{state | received?: state.received? or newline?}
    {state, actions} =
      cond do
        state.reported? -> {state, actions}
        byte_size(state.bytes) + byte_size(chunk) > state.limit ->
          reply(state, error(state, :probe_oversize), actions)
        true -> {%{state | bytes: state.bytes <> chunk}, actions}
      end

    if state.kind == :native and state.received? and not state.receipt? and
         not state.receipt_pending? and not state.down? do
      {%{state | receipt_pending?: true}, actions ++ [:receipt]}
    else
      {state, actions}
    end
  end
  defp event(state, :eof, actions), do: {%{state | eof?: true}, actions}
  defp event(state, {:exit, status}, actions) when is_integer(status),
    do: {%{state | exit: status}, actions}
  defp event(state, :port_down, actions) do
    state = %{state | down?: true}
    if not state.reported? and not (state.eof? and is_integer(state.exit)),
      do: reply(state, error(state, :probe_closed), actions),
      else: {state, actions}
  end
  defp event(state, :receipt_sent, actions),
    do: {%{state | receipt?: true, receipt_pending?: false}, actions}
  defp event(state, :receipt_busy, actions) do
    {state, actions} = reply(state, error(state, :probe_receipt_busy), actions)
    {state, actions ++ [:retry_receipt]}
  end
  defp event(state, :receipt_closed, actions),
    do: reply(%{state | receipt_pending?: false}, error(state, :probe_closed), actions)
  defp event(state, :retry_receipt, actions) do
    if not state.down? and not state.receipt?, do: {state, actions ++ [:receipt]}, else: {state, actions}
  end
  defp event(state, :caller_down, actions),
    do: {%{state | reported?: true, bytes: <<>>}, actions}
  defp event(state, :deadline, actions), do: {state, actions}
  defp event(state, :port_exit, actions), do: {state, actions}

  defp finish(state, actions) do
    complete? = state.eof? and is_integer(state.exit)
    {state, actions} =
      if complete? and not state.reported? do
        result =
          cond do
            state.exit != 0 -> {:error, %{reason: :probe_exit, exit_status: state.exit}}
            state.kind == :native and not state.received? ->
              {:error, %{reason: :probe_incomplete_response, received_bytes: byte_size(state.bytes)}}
            true -> {:ok, state.bytes}
          end
        reply(state, result, actions)
      else
        {state, actions}
      end

    cond do
      complete? and state.down? and not state.retired? ->
        {%{state | retired?: true}, actions ++ [:retired]}
      complete? and not state.down? and not state.closing? ->
        {%{state | closing?: true}, actions ++ [:close]}
      true -> {state, actions}
    end
  end

  defp reply(%{reported?: true} = state, _, actions), do: {state, actions}
  defp reply(state, result, actions),
    do: {%{state | reported?: true, bytes: <<>>}, actions ++ [{:reply, result}]}

  defp error(%{kind: :external}, reason), do: {:error, %{reason: reason, effect: :possible}}
  defp error(_, reason), do: {:error, %{reason: reason}}
end
