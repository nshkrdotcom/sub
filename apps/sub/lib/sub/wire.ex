defmodule Sub.Wire do
  @moduledoc false
  use Boundary, type: :strict, deps: [Sub.Contract], exports: []
  defdelegate encode(kind, request, epoch, payload), to: Sub.Wire.Frame
  defdelegate decode(frame), to: Sub.Wire.Frame
  defdelegate channel(channel), to: Sub.Wire.Frame

  def transcript(hello, nonce) do
    fields = [:namespace_id, :session_id, :incarnation, :vm_identity, :client_nonce]

    [
      Enum.map(fields, &Base.decode16!(Map.fetch!(hello, &1), case: :lower)),
      nonce,
      <<1, 0, if(hello.takeover, do: 1, else: 0)>>
    ]
    |> :erlang.iolist_to_binary()
  end

  def proof(secret, role, transcript) when role in [:client, :server] do
    label = if role == :client, do: "SP1/client", else: "SP1/server"
    :crypto.mac(:hmac, :sha256, secret, [label, transcript])
  end
end
