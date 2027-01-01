defmodule SubCore.Slots do
  @moduledoc false
  alias SubCore.Contract.Error
  @ordinary_slots 1..60
  @progress_slots 61..63
  @stop_slot 64
  def all_slots, do: 1..@stop_slot

  def deadline(opts, sampled_at, default \\ 5000) do
    with true <- Keyword.keyword?(opts),
         true <- length(opts) == length(Keyword.keys(opts) |> Enum.uniq()),
         false <- Keyword.has_key?(opts, :timeout) and Keyword.has_key?(opts, :deadline),
         ms when is_integer(ms) and ms in 1..86_400_000 <- Keyword.get(opts, :timeout, default),
         at when is_integer(at) <- Keyword.get(opts, :deadline, sampled_at + ms),
         true <- at <= sampled_at + 86_400_000 do
      if at > sampled_at, do: {:ok, at}, else: {:error, Error.new(:timeout, :request, :safe)}
    else
      _ -> invalid()
    end
  end

  def trace(nil), do: {:ok, nil}

  def trace(%{trace_id: <<t::128>>, span_id: <<s::64>>, parent_span_id: parent} = trace)
      when map_size(trace) == 3 and t > 0 and s > 0 and parent != <<0::64>> and
             (is_nil(parent) or (is_binary(parent) and byte_size(parent) == 8)) do
    {:ok, <<t::128, s::64, parent || <<0::64>>::binary>>}
  end

  def trace(_), do: invalid()
  def mutation({:bound, {_, id}, {:independent_start, _}}), do: id
  def mutation({:bound, _, op}), do: mutation(op)
  def mutation({:write, _, opts}), do: opts[:op_id]
  def mutation(_), do: nil

  def loss({_, op}, code),
    do: {:error, %{Error.new(code, :request, :reconcile) | operation_id: op}}

  def loss(_, code), do: {:error, Error.new(code, :request, :reconcile)}

  def local_wait(key) do
    {:error, error} = loss(key, :timeout)
    {:error, %{error | stage: :await, detail: %{scope: :local_wait}}}
  end

  def normalize(:close_stdin), do: {:close_stdin, []}
  def normalize(k) when k in [:interrupt, :cancel, :kill], do: {:control, k, []}
  def normalize({:write_status, id}), do: {:op_status, id}

  def normalize({:write, bytes, opts}) do
    if Keyword.keyword?(opts) and Keyword.has_key?(opts, :op_id) and
         Keyword.has_key?(opts, :expected_offset) and not Keyword.has_key?(opts, :timeout),
       do: {:write, bytes, opts},
       else: :invalid
  end

  def normalize(op) when op in [:status, :monitor, :forget], do: op

  def normalize(op)
      when is_tuple(op) and
             elem(op, 0) in [:read, :ack, :wait, :ack_monitor, :demonitor, :await_write],
      do: op

  def normalize(_), do: :invalid

  # Keep one stop-only slot even if both ordinary and progress calls fill up.
  # Progress calls can also use ordinary capacity, but never the stop slot.
  def slots_for({:bound, _, op}), do: slots_for(op)

  def slots_for({:control, kind, _}) when kind in [:kill, :cancel],
    do: [@stop_slot | Enum.to_list(1..63)]

  def slots_for(op) do
    if progress?(op),
      do: Enum.to_list(@progress_slots) ++ Enum.to_list(@ordinary_slots),
      else: @ordinary_slots
  end

  defp progress?({:control, :interrupt, _}), do: true
  defp progress?({:ack, _, _}), do: true
  defp progress?({:ack_monitor, _, _}), do: true
  defp progress?({:demonitor, _}), do: true
  defp progress?({:close_stdin, _}), do: true
  defp progress?({:renew, _}), do: true
  defp progress?(:disconnect_independent), do: true
  defp progress?(:forget), do: true
  defp progress?(_), do: false
  defp invalid, do: {:error, Error.new(:invalid_spec, :validation)}
end
