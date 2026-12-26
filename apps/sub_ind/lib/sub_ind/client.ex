defmodule SubInd.Client do
  @moduledoc "Immutable execution host and trusted route. Construction performs no I/O."
  alias SubCore.Contract.Error
  @enforce_keys [:host, :route]
  @derive {Inspect, only: [:host]}
  defstruct @enforce_keys

  @type t :: %__MODULE__{host: binary(), route: :local | map()}
  @spec new(keyword()) :: {:ok, t()} | {:error, Error.t()}
  def new(opts) do
    if Keyword.keyword?(opts) and Keyword.keys(opts) == Enum.uniq(Keyword.keys(opts)),
      do: client(Keyword.get(opts, :route, :local), opts),
      else: invalid()
  rescue
    _ -> invalid()
  end

  defp client(:local, opts) do
    host = Keyword.get(opts, :host_id, Application.get_env(:sub_ind, :host_id, "local"))

    if valid?(host) and Keyword.keys(opts) -- [:route, :host_id] == [],
      do: {:ok, %__MODULE__{host: host, route: :local}},
      else: invalid()
  end

  defp client({:agent, host}, opts) do
    with true <- valid?(host) and Keyword.keys(opts) -- [:route, :routes] == [],
         %{
           address: address,
           port: port,
           certfile: crt,
           keyfile: key,
           cacertfile: ca,
           profiles: profiles
         } = route
         when port in 1..65_535 and is_map(profiles) and map_size(route) == 6 <-
           get_in(opts, [:routes, host]),
         true <- Enum.all?(profiles, &profile?/1),
         true <- Enum.all?([address, crt, key, ca], &text?/1) do
      {:ok, %__MODULE__{host: host, route: route}}
    else
      _ -> invalid()
    end
  end

  defp client(_, _), do: invalid()

  defp profile?({k, v}),
    do:
      valid?(k) and k != "local-explicit" and is_binary(v) and
        Regex.match?(~r/\A[0-9a-f]{64}\z/, v)

  defp text?(s),
    do: is_binary(s) and byte_size(s) > 0 and String.valid?(s) and not String.contains?(s, <<0>>)

  defp valid?(s), do: text?(s) and byte_size(s) <= 256

  defp invalid, do: {:error, Error.new(:invalid_spec, :route)}
end
