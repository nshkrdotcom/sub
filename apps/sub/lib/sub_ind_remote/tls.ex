defmodule SubIndRemote.TLS do
  @moduledoc false
  @behaviour SubCore.Transport.Adapter
  import SubAgent.TLS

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
