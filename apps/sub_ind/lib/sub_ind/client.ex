defmodule SubInd.Client do
  @moduledoc """
  Immutable execution host and trusted route. Construction performs no I/O.

  Use `new/1` with an explicit authenticated agent route. Local clients are
  constructed by `SubIndLocal.client/1` from the separately installed local
  provider. Credentials are excluded from inspection and recovery anchors.
  """
  alias SubCore.Contract.Error
  @enforce_keys [:host, :route, :provider]
  @derive {Inspect, only: [:host]}
  defstruct @enforce_keys

  @type t :: %__MODULE__{host: binary(), route: :local | map(), provider: module() | nil}
  @spec new(keyword()) :: {:ok, t()} | {:error, Error.t()}
  def new(opts) do
    with true <- Keyword.keyword?(opts),
         keys = Keyword.keys(opts),
         true <- keys == Enum.uniq(keys) and keys -- [:route, :routes] == [],
         {:agent, host} <- Keyword.get(opts, :route),
         true <- host?(host),
         routes when is_map(routes) <- Keyword.get(opts, :routes),
         route <- Map.get(routes, host),
         true <- route?(route) do
      {:ok, %__MODULE__{host: host, route: route, provider: nil}}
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
          certfile: crt,
          keyfile: key,
          cacertfile: ca,
          profiles: profiles
        } = route
      )
      when port in 1..65_535 and is_map(profiles) and map_size(route) == 6 do
    Enum.all?(profiles, &profile?/1) and Enum.all?([address, crt, key, ca], &text?/1)
  end

  def route?(_), do: false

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
