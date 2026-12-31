defmodule SubInd.Local.Transport.Socket do
  @moduledoc false
  @behaviour SubCore.Transport.Adapter
  alias SubCore.Contract.Error

  def open(endpoint, timeout, controller) do
    options = [
      {:inet_backend, :inet},
      :binary,
      packet: 4,
      packet_size: SubCore.Wire.Frame.packet_limit(),
      active: false,
      send_timeout: timeout,
      send_timeout_close: true
    ]

    case :gen_tcp.connect({:local, String.to_charlist(endpoint)}, 0, options, timeout) do
      {:ok, socket} -> adopt(socket, controller)
      _ -> {:error, Error.new(:unreachable, :attach, :reconcile)}
    end
  rescue
    _ -> {:error, Error.new(:unreachable, :attach, :reconcile)}
  end

  @impl true
  def adopt(socket, controller) do
    with :ok <- :gen_tcp.controlling_process(socket, self()),
         :ok <- :inet.setopts(socket, active: :once) do
      {:ok,
       %{
         port: socket,
         adapter: :socket,
         transport: __MODULE__,
         controller: controller,
         request: 0,
         epoch: 0,
         event_pending: nil
       }}
    else
      _ ->
        :gen_tcp.close(socket)
        {:error, Error.new(:unreachable, :attach, :reconcile)}
    end
  end

  @impl true
  def send_frame(%{port: socket}, frame, left) do
    with :ok <- :inet.setopts(socket, send_timeout: left),
         :ok <- :gen_tcp.send(socket, frame),
         do: :ok,
         else: (_ -> {:error, :closed})
  end

  @impl true
  def normalize(%{port: socket}, {:tcp, socket, bytes}), do: {:data, bytes}
  def normalize(%{port: socket}, {:tcp_closed, socket}), do: {:closed, :closed}
  def normalize(%{port: socket}, {:tcp_error, socket, reason}), do: {:closed, reason}
  def normalize(_, _), do: :ignore

  @impl true
  def rearm(%{port: socket}), do: :inet.setopts(socket, active: :once)

  @impl true
  def close(%{port: socket}) do
    :gen_tcp.close(socket)
    :ok
  rescue
    _ -> :ok
  end
end
