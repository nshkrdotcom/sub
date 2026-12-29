defmodule SubInd.Transport.TLS do
  @moduledoc false
  @behaviour SubInd.Transport.Adapter

  def open(address, port, options, timeout),
    do: :ssl.connect(String.to_charlist(address), port, options, timeout)

  def protocol(socket), do: :ssl.negotiated_protocol(socket)
  def timeout(socket, milliseconds), do: :ssl.setopts(socket, send_timeout: milliseconds)
  def send_bytes(socket, bytes), do: :ssl.send(socket, bytes)
  def receive_bytes(socket, milliseconds), do: :ssl.recv(socket, 0, milliseconds)
  def close_socket(socket), do: :ssl.close(socket, 0)

  @impl true
  def adopt(socket, controller) do
    # The process performing the handshake is the Connection owner. Transfer
    # authority before enabling active-once; a failed transfer closes the socket.
    with :ok <- :ssl.controlling_process(socket, self()),
         :ok <-
           :ssl.setopts(socket, packet_size: SubCore.Wire.Frame.packet_limit(), active: :once) do
      {:ok,
       %{
         adapter: :tls,
         transport: __MODULE__,
         port: socket,
         controller: controller,
         request: 0,
         epoch: 0,
         event_pending: nil
       }}
    else
      error ->
        close_socket(socket)
        error
    end
  end

  @impl true
  def send_frame(%{port: socket}, frame, left) do
    with :ok <- timeout(socket, left),
         :ok <- send_bytes(socket, frame),
         do: :ok,
         else: (_ -> {:error, :closed})
  end

  @impl true
  def normalize(%{port: socket}, {:ssl, socket, bytes}), do: {:data, bytes}
  def normalize(%{port: socket}, {:ssl_closed, socket}), do: {:closed, :closed}
  def normalize(%{port: socket}, {:ssl_error, socket, reason}), do: {:closed, reason}
  def normalize(_, _), do: :ignore

  @impl true
  def rearm(%{port: socket}), do: :ssl.setopts(socket, active: :once)

  @impl true
  def close(%{port: socket}) do
    close_socket(socket)
    :ok
  rescue
    _ -> :ok
  end
end
