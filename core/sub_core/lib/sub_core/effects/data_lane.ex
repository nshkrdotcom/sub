defmodule SubCore.Effects.DataLane do
  @moduledoc false
  use GenServer, restart: :temporary
  alias SubCore.{Context, Wire}
  alias SubCore.Wire.DataBinding
  alias SubCore.Contract.Error

  # The controller reserves/registers the actor before sending activate. Init
  # performs no socket, Port, bridge or native endpoint operation.
  def start(
        transport,
        %{owner: owner, grant: grant, binding: binding, observer: {observer, custody_grant}} =
          options
      )
      when owner == self() do
    with {:ok, left} <- remaining(binding.deadline),
         :ok <-
           GenServer.call(
             observer,
             {:data_starting, owner, custody_grant, grant, binding.token},
             left
           ) do
      # The owner's DOWN starts disposal. A parent link would terminate this
      # actor before it could deliver the original physical disposal receipt.
      GenServer.start(__MODULE__, {transport, options}, timeout: max(1, binding.deadline - now()))
    end
  catch
    :exit, _ -> {:error, Error.new(:guardian_lost, :data, :reconcile)}
  end

  def activate(pid, grant), do: GenServer.cast(pid, {:activate, grant})

  def request(pid, grant, token, kind, payload, deadline, trace),
    do: send(pid, {:request, grant, token, kind, payload, deadline, trace})

  def retire(pid, grant), do: GenServer.cast(pid, {:retire, grant})

  @impl true
  def init({transport, %{owner: owner, grant: grant, binding: binding} = options}) do
    Process.flag(:trap_exit, true)
    monitor = Process.monitor(owner)

    with :ok <- claim(options) do
      {:ok,
       %{
         transport: transport,
         owner: owner,
         owner_monitor: monitor,
         grant: grant,
         binding: binding,
         options: options,
         phase: :dormant,
         conn: nil,
         pending: nil,
         timer: nil,
         observer: options[:observer],
         trace: options[:trace],
         bridge_exit: nil,
         bridge_eof: false,
         unresolved?: false
       }}
    else
      error -> {:stop, error}
    end
  end

  defp claim(%{owner: owner, grant: grant, binding: binding, observer: {observer, custody_grant}}) do
    with {:ok, left} <- remaining(binding.deadline) do
      GenServer.call(
        observer,
        {:data_claim, owner, custody_grant, grant, self(), binding.token},
        left
      )
    end
  catch
    :exit, _ -> {:error, Error.new(:guardian_lost, :data, :reconcile)}
  end

  @impl true
  def handle_cast({:activate, grant}, %{grant: grant, phase: :dormant} = s) do
    result = with :ok <- authorize_open(s), do: s.transport.open(s.options, self())

    case result do
      {:ok, conn} ->
        s = %{s | conn: conn, phase: :handshake}

        case submit(
               s,
               :association,
               :hello,
               DataBinding.hello(s.binding),
               s.binding.deadline,
               s.trace
             ) do
          {:ok, next} -> {:noreply, next}
          {:error, error, next} -> lost(next, error)
        end

      {:error, error} ->
        lost(s, error)
    end
  end

  def handle_cast({:retire, grant}, %{grant: grant} = s),
    do: lost(s, Error.new(:stale_attachment, :data, :reconcile))

  def handle_cast(_, s), do: {:noreply, s}

  # START and the association receipt arrive on different connections. Keep
  # the sole admitted demand here until authentication, with its original end.
  @impl true
  def handle_info(
        {:request, grant, _, _, _, _, _} = demand,
        %{grant: grant, phase: :handshake} = s
      ),
      do: {:noreply, %{s | phase: {:handshake, demand}}}

  def handle_info(
        {:request, grant, token, kind, payload, deadline, trace},
        %{grant: grant, phase: :ready, pending: nil} = s
      )
      when kind in [:write, :close_stdin, :op_status, :credit, :ack] do
    case submit(s, token, kind, payload, deadline, trace) do
      {:ok, next} ->
        {:noreply, next}

      {:error, error, next} ->
        send(s.owner, {:data_completed, s.grant, s.binding.token, token, {:error, error}})
        if error.detail[:effect] == :not_applied, do: {:noreply, next}, else: lost(next, error)
    end
  end

  def handle_info({:request, grant, token, _, _, _, _}, %{grant: grant} = s) do
    send(
      s.owner,
      {:data_completed, grant, s.binding.token, token,
       {:error, Error.new(:busy, :data, :safe, %{effect: :not_applied})}}
    )

    {:noreply, s}
  end

  def handle_info({:DOWN, ref, :process, owner, _}, %{owner_monitor: ref, owner: owner} = s),
    do: lost(s, Error.new(:stale_attachment, :data, :reconcile))

  def handle_info({:timeout, timer, :data_timeout}, %{timer: timer} = s),
    do: lost(s, Error.new(:timeout, :data, :reconcile))

  def handle_info(
        {:timeout, timer, :data_disposal_receipt},
        %{timer: timer, phase: :disposed} = s
      ),
      do: disposed(%{s | timer: nil})

  def handle_info({:timeout, timer, :disposal_timeout}, %{timer: timer, phase: :retiring} = s) do
    send(s.owner, {:data_unresolved, s.grant, s.binding.token, self()})
    observe(s, :unresolved)
    {:noreply, %{s | unresolved?: true, timer: nil}}
  end

  def handle_info(message, %{conn: conn} = s) when not is_nil(conn) do
    case s.transport.normalize(conn, message) do
      {:data, bytes} -> packet(s, bytes)
      {:exit_status, code} -> bridge_terminal(%{s | bridge_exit: code})
      :eof -> bridge_terminal(%{s | bridge_eof: true})
      {:closed, _} -> lost(s, Error.new(:unreachable, :data, :reconcile, %{effect: :possible}))
      :ignore -> {:noreply, s}
    end
  end

  def handle_info(_, s), do: {:noreply, s}

  defp submit(s, token, kind, payload, deadline, trace) do
    with {:ok, left} <- remaining(deadline),
         {:ok, bytes, sent} <-
           Wire.propose(s.conn, kind, payload, Context.new(trace, :crypto.strong_rand_bytes(40))),
         :ok <- s.transport.send_frame(s.conn, bytes, left),
         :ok <- s.transport.rearm(s.conn) do
      timer = :erlang.start_timer(max(0, deadline - now()), self(), :data_timeout)
      {:ok, %{s | conn: sent, pending: {token, kind, sent}, timer: timer}}
    else
      {:error, %Error{} = error} ->
        {:error, error, s}

      {:error, :invalid_frame} ->
        {:error, Error.new(:invalid_spec, :data, :safe, %{effect: :not_applied}), s}

      {:error, :busy} ->
        {:error, Error.new(:busy, :data, :safe, %{effect: :not_applied}), s}

      _ ->
        {:error, Error.new(:outcome_unknown, :data, :reconcile, %{effect: :possible}), s}
    end
  end

  defp packet(%{phase: :retiring} = s, _), do: {:noreply, s}

  defp packet(%{pending: {token, kind, sent}} = s, bytes) do
    with {:ok, frame} <- Wire.decode(bytes) do
      case Wire.response(sent, kind, frame) do
        {:ok, value, frames, _} ->
          cancel_timer(s)
          next = %{s | pending: nil, timer: nil}

          if token == :association do
            if DataBinding.ready?(s.binding, value) and s.transport.ready(s.conn) == :ok do
              send(s.owner, {:data_ready, s.grant, s.binding.token, self()})
              observe(s, :live)
              ready = %{next | phase: :ready}

              case s.phase do
                {:handshake, demand} -> handle_info(demand, ready)
                :handshake -> {:noreply, ready}
              end
            else
              lost(next, Error.new(:protocol_mismatch, :data, :reconcile))
            end
          else
            send(
              s.owner,
              {:data_completed, s.grant, s.binding.token, token, {:ok, value, frames}}
            )

            {:noreply, next}
          end

        {:error, %Error{code: :protocol_mismatch} = error, _} ->
          lost(s, error)

        {:error, error, _} when token == :association ->
          lost(s, error)

        {:error, error, _} ->
          cancel_timer(s)
          send(s.owner, {:data_completed, s.grant, s.binding.token, token, {:error, error}})
          {:noreply, %{s | pending: nil, timer: nil}}
      end
    else
      _ -> lost(s, Error.new(:protocol_mismatch, :data, :reconcile))
    end
  end

  defp packet(s, _), do: lost(s, Error.new(:protocol_mismatch, :data, :reconcile))

  defp lost(%{phase: phase} = s, _) when phase in [:retiring, :disposed], do: {:noreply, s}

  defp lost(s, error) do
    cancel_timer(s)

    if s.pending && elem(s.pending, 0) != :association,
      do:
        send(
          s.owner,
          {:data_completed, s.grant, s.binding.token, elem(s.pending, 0), {:error, error}}
        )

    send(s.owner, {:data_lost, s.grant, s.binding.token, self(), error})
    observe(s, :retiring)

    case if(s.conn, do: s.transport.retire(s.conn), else: :disposed) do
      :pending ->
        timer = :erlang.start_timer(10_000, self(), :disposal_timeout)
        # Native conditional UNBIND closes the far endpoint. Wait for actual
        # bridge exit/EOF; Port.close alone cannot release this physical charge.
        {:noreply, %{s | phase: :retiring, pending: nil, timer: timer}}

      :disposed ->
        disposed(%{s | conn: nil, pending: nil, timer: nil, phase: :disposed})
    end
  end

  defp bridge_terminal(%{bridge_exit: exit, bridge_eof: true} = s) when is_integer(exit) do
    error = Error.new(:unreachable, :data, :reconcile, %{effect: :possible})

    if s.pending && elem(s.pending, 0) != :association,
      do:
        send(
          s.owner,
          {:data_completed, s.grant, s.binding.token, elem(s.pending, 0), {:error, error}}
        )

    if s.phase != :retiring,
      do: send(s.owner, {:data_lost, s.grant, s.binding.token, self(), error})

    cancel_timer(s)
    disposed(%{s | conn: nil, pending: nil, timer: nil, phase: :disposed})
  end

  defp bridge_terminal(s), do: {:noreply, s}

  defp authorize_open(%{observer: {observer, custody_grant}} = s)
       when is_pid(observer) or is_atom(observer) do
    with {:ok, left} <- remaining(s.binding.deadline),
         do:
           GenServer.call(
             observer,
             {:data_activate, custody_grant, s.grant, self(), s.binding.token},
             left
           )
  catch
    :exit, _ -> {:error, Error.new(:guardian_lost, :data, :safe, %{effect: :not_applied})}
  end

  defp authorize_open(_),
    do: {:error, Error.new(:invalid_spec, :data, :safe, %{effect: :not_applied})}

  defp remaining(deadline) do
    case deadline - now() do
      n when n > 0 -> {:ok, n}
      _ -> {:error, Error.new(:timeout, :data, :safe, %{effect: :not_applied})}
    end
  end

  defp now, do: System.monotonic_time(:millisecond)
  defp cancel_timer(%{timer: nil}), do: :ok
  defp cancel_timer(%{timer: timer}), do: Process.cancel_timer(timer)

  defp observe(%{observer: {observer, custody_grant}} = s, phase)
       when is_pid(observer) or is_atom(observer) do
    GenServer.call(
      observer,
      {:data_observation, custody_grant, s.grant, self(), s.binding.token, phase},
      1000
    )
  catch
    :exit, _ -> {:error, :observation_unavailable}
  end

  defp observe(_, _), do: {:error, :observation_unavailable}

  defp disposed(s) do
    case observe(s, :disposed) do
      :ok ->
        send(s.owner, {:data_disposed, s.grant, s.binding.token, self()})
        {:stop, :normal, s}

      _ ->
        # Physical disposal is retained by this actor until its exact receipt
        # is recorded. A ledger restart cannot turn lost messaging into zero
        # debt, nor discard the eventual proof by killing its only owner.
        timer = :erlang.start_timer(250, self(), :data_disposal_receipt)
        {:noreply, %{s | timer: timer, phase: :disposed}}
    end
  end

  @impl true
  def format_status(status),
    do: status |> Map.put(:state, :redacted) |> Map.put(:message, :redacted)

  @impl true
  def terminate(_, %{conn: nil}), do: :ok
  def terminate(_, s), do: s.transport.retire(s.conn)
end
