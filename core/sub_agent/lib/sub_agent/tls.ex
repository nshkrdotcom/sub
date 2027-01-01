defmodule SubAgent.TLS do
  @moduledoc false

  def open(address, port, options, timeout) do
    with {:ok, numeric} <- :inet.parse_strict_address(String.to_charlist(address)),
         do: :ssl.connect(numeric, port, options, timeout)
  end

  def protocol(socket), do: :ssl.negotiated_protocol(socket)
  def timeout(socket, milliseconds), do: :ssl.setopts(socket, send_timeout: milliseconds)
  def send_bytes(socket, bytes), do: :ssl.send(socket, bytes)
  def receive_bytes(socket, milliseconds), do: :ssl.recv(socket, 0, milliseconds)
  def close_socket(socket), do: :ssl.close(socket, 0)
end
