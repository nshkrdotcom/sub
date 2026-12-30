defmodule SubAgent.TLS do
  @moduledoc false

  def open(address, port, options, timeout),
    do: :ssl.connect(String.to_charlist(address), port, options, timeout)

  def protocol(socket), do: :ssl.negotiated_protocol(socket)
  def timeout(socket, milliseconds), do: :ssl.setopts(socket, send_timeout: milliseconds)
  def send_bytes(socket, bytes), do: :ssl.send(socket, bytes)
  def receive_bytes(socket, milliseconds), do: :ssl.recv(socket, 0, milliseconds)
  def close_socket(socket), do: :ssl.close(socket, 0)
end
