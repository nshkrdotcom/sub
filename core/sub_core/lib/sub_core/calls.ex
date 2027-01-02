defmodule SubCore.Calls do
  @moduledoc false
  alias SubCore.Contract.Error
  # Preserve control order while passing queued data and observations.
  def enqueue(queue, %{op: {:control, kind, _}} = call) do
    {controls, rest} =
      Enum.split_while(queue, fn
        %{op: {:control, other, _}} -> kind == :interrupt or other != :interrupt
        _ -> false
      end)

    controls ++ [call | rest]
  end

  def enqueue(queue, call), do: queue ++ [call]

  def internal(s, op, f),
    do: %{
      s
      | active: %{
          id: nil,
          op: op,
          deadline: f.now + 5000,
          abandoned?: false,
          sent_start?: false,
          sent?: false
        }
    }

  def run(s, action, continuation) do
    token = s.serial + 1
    flight = %{token: token, action: action, continuation: continuation}
    {%{s | serial: token, flight: flight}, [{:io, token, action, s.active.deadline}]}
  end

  def adopt(s, owner) do
    token = s.serial + 1

    {%{s | serial: token, owner: if(owner, do: %{pid: owner, token: token})},
     [{:watch_owner, owner, token}]}
  end

  def stale(s) do
    snapshot = if s.snapshot, do: %{s.snapshot | freshness: :stale}, else: nil
    %{s | connection: nil, snapshot: snapshot, event_ack: nil}
  end

  def expired?(s, f), do: s.active.abandoned? or s.active.deadline <= f.now

  def prepend({s, effects}, previous), do: {s, previous ++ effects}
  def error(code, stage, retry \\ :never), do: {:error, Error.new(code, stage, retry)}
  def hex(b), do: Base.encode16(b, case: :lower)

  def expire(s, id, reason) do
    effect =
      if reason == :timeout,
        do: {:finish, id, error(:timeout, :request, :safe)},
        else: {:release, id}

    case Map.pop(s.waiting, id) do
      {%{}, waiting} ->
        {%{s | waiting: waiting}, [effect]}

      {nil, _} ->
        case Enum.split_with(s.queue, &(&1.id == id)) do
          {[_], rest} -> {%{s | queue: rest}, [effect]}
          _ -> {s, []}
        end
    end
  end

  def enqueue_call(s, id, caller, op, deadline, f) do
    active_count = if s.active && s.active.id, do: 1, else: 0

    cond do
      deadline <= f.now ->
        {s, [{:finish, id, error(:timeout, :request, :safe)}]}

      length(s.queue) + map_size(s.waiting) + active_count +
        if(s.stop_flight, do: 1, else: 0) + if(s.progress_flight, do: 1, else: 0) >= 64 ->
        {s, [{:finish, id, error(:busy, :request, :safe)}]}

      true ->
        call = %{
          id: id,
          caller: caller,
          op: op,
          deadline: deadline,
          generation: s.connection && s.connection.generation,
          op_id: f.op_id,
          monitor_ref: f.monitor_ref,
          abandoned?: false,
          sent_start?: false,
          sent?: false
        }

        {%{s | queue: enqueue(s.queue, call)}, []}
    end
  end

  def finish_call(s, result, f, stop?, timeout) do
    call = s.active

    effects =
      cond do
        is_nil(call.id) -> []
        call.abandoned? -> [{:release, call.id}]
        expired?(s, f) -> [{:finish, call.id, timeout}]
        true -> [{:finish, call.id, result}]
      end

    s = %{s | active: nil, stopping?: stop?}
    {s, if(stop?, do: [:stop | effects], else: effects)}
  end

  alias SubCore.Contract.{WriteReceipt, WriteStatus}

  def dispatch(s, kind, payload, next, policy) do
    active = %{s.active | sent?: true} |> Map.put(:observed_event, s.last_event)

    run(
      %{s | active: active},
      {:request, s.connection.generation, kind, payload},
      {:requested, kind, payload, next, policy}
    )
  end

  def submitted(
        %{flight: %{token: token, action: {:request, _, :start, _}}, active: active} = s,
        token
      ),
      do: %{s | active: %{active | sent_start?: true}, acquisition: :unknown}

  def submitted(s, _), do: s

  def observe_write(s, step, value) do
    op = elem(step, 1)

    with {:ok, receipt} <- WriteReceipt.decode(value, op),
         {:ok, latest} <- WriteReceipt.observe(s.latest_write, receipt) do
      s = %{s | latest_write: latest}

      case step do
        {:write_result, _, offset, length}
        when receipt.input_offset === offset and receipt.accepted_bytes === length ->
          {:ok, s, receipt}

        {:write_result, _, _, _} ->
          {:error, op}

        {:write_status, _, :wait} when receipt.state == :accepted ->
          {:park, s}

        {:write_status, _, _} ->
          {:ok, s, struct!(WriteStatus, Map.from_struct(receipt))}
      end
    else
      _ -> {:error, op}
    end
  end

  def disconnected_waiters(s, result) do
    effects = Enum.map(s.waiting, fn {id, _} -> {:finish, id, result} end)
    {%{s | waiting: %{}}, effects}
  end

  def disconnect(s, result) do
    effects = if s.connection, do: [{:close, s.connection.generation}], else: []
    prepend(disconnected_waiters(stale(s), result), effects)
  end

  # A busy read at the live tail needs new bytes, a gap or an end. Events
  # for the other channel and stdin cannot change that answer. Apply the
  # same predicate when an event races the busy reply and after parking.
  defp wake?(%{op: {:read, channel, cursor, _}}, %{freshness: :authoritative, streams: streams}) do
    case streams[Atom.to_string(channel)] do
      %{"closed" => false, "next" => tail} -> tail != Integer.to_string(cursor)
      _ -> true
    end
  end

  defp wake?(_, _), do: true

  def resume_waiters(%{waiting: waiting} = s) when map_size(waiting) == 0, do: s

  def resume_waiters(s) do
    {ready, parked} = Enum.split_with(s.waiting, fn {_, call} -> wake?(call, s.snapshot) end)
    resumed = ready |> Enum.map(&elem(&1, 1)) |> Enum.sort_by(& &1.deadline)
    %{s | waiting: Map.new(parked), queue: s.queue ++ resumed}
  end

  def park_call(s) do
    if s.last_event > Map.get(s.active, :observed_event, -1) and wake?(s.active, s.snapshot) do
      {%{s | active: nil, queue: s.queue ++ [s.active]}, []}
    else
      {%{s | active: nil, waiting: Map.put(s.waiting, s.active.id, s.active)}, []}
    end
  end

  def control_rank(:none), do: 0
  def control_rank(:cancel), do: 1
  def control_rank(:kill), do: 2
end
