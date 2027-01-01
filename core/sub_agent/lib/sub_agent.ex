defmodule SubAgent do
  @moduledoc "Pinned agent route returned by SubRemote.client/1. Construct it through the product API. Keep credentials private."
  use Boundary,
    type: :strict,
    deps: [SubCore, SubCore.Context],
    exports: [Exchange, TLS, DataLane, DataTransport, Direct]

  alias SubCore.Contract.Error
  @derive {Inspect, only: [:host]}
  defstruct [:host, :route]
  @type t :: %__MODULE__{host: binary(), route: map()}

  @doc false
  def valid_launch?(c, {:profile, name}, args) do
    Map.has_key?(c.route.profiles, name) and is_list(args) and length(args) <= 256 and
      Enum.all?(
        args,
        &(is_binary(&1) and byte_size(&1) <= 65_536 and String.valid?(&1) and
            not String.contains?(&1, <<0>>))
      )
  end

  def valid_launch?(_, _, _), do: false

  @doc false
  def client(opts) do
    with true <- Keyword.keyword?(opts),
         keys = Keyword.keys(opts),
         true <- keys == Enum.uniq(keys) and keys -- [:route, :routes] == [],
         {:agent, host} <- Keyword.get(opts, :route),
         true <- host?(host),
         routes when is_map(routes) <- Keyword.get(opts, :routes),
         route <- Map.get(routes, host),
         true <- route?(route) do
      {:ok, %__MODULE__{host: host, route: route}}
    else
      _ -> invalid()
    end
  rescue
    _ -> invalid()
  end

  @doc false
  def route?(
        %{
          address: address,
          port: port,
          data_address: data_address,
          data_port: data_port,
          server_name: server_name,
          certfile: crt,
          keyfile: key,
          cacertfile: ca,
          profiles: profiles
        } = route
      )
      when port in 1..65_535 and data_port in 1..65_535 and is_map(profiles) and
             map_size(route) == 9 do
    Enum.all?(profiles, &profile?/1) and
      Enum.all?([address, data_address, server_name, crt, key, ca], &text?/1) and
      Enum.all?([address, data_address], &numeric_address?/1) and
      byte_size(address) <= 255 and byte_size(data_address) <= 255 and
      byte_size(server_name) <= 255 and
      {address, port} != {data_address, data_port} and
      Enum.all?([crt, key, ca], &(Path.type(&1) == :absolute))
  end

  def route?(_), do: false

  defp numeric_address?(address),
    do: match?({:ok, _}, :inet.parse_strict_address(String.to_charlist(address)))

  @doc false
  def data_endpoint(%{data_address: address, data_port: port}) do
    host = if String.contains?(address, ":"), do: "[" <> address <> "]", else: address
    "tls://" <> host <> ":" <> Integer.to_string(port)
  end

  @doc false
  def host?(s), do: text?(s) and byte_size(s) <= 256

  defp profile?({k, v}),
    do:
      host?(k) and k != "local-explicit" and is_binary(v) and
        Regex.match?(~r/\A[0-9a-f]{64}\z/, v)

  defp text?(s),
    do: is_binary(s) and byte_size(s) > 0 and String.valid?(s) and not String.contains?(s, <<0>>)

  defp invalid, do: {:error, Error.new(:invalid_spec, :route)}
end
