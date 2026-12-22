defmodule SubInd.Client do
  @moduledoc "Immutable execution host and trusted route. Construction performs no I/O."
  @enforce_keys [:host, :route]
  @derive {Inspect, only: [:host]}
  defstruct @enforce_keys

  @type t :: %__MODULE__{host: binary(), route: :local | map()}
  @spec new(keyword()) :: {:ok, t()} | {:error, SubCore.Contract.Error.t()}
  def new(opts) do
    with true <- Keyword.keyword?(opts) and Keyword.keys(opts) == Enum.uniq(Keyword.keys(opts)) do
      case Keyword.get(opts, :route, :local) do
        :local ->
          host = Keyword.get(opts, :host_id, Application.get_env(:sub_ind, :host_id, "local"))

          if valid?(host) and Keyword.keys(opts) -- [:route, :host_id] == [],
            do: {:ok, %__MODULE__{host: host, route: :local}},
            else: invalid()

        {:agent, host} when is_binary(host) and byte_size(host) in 1..256 ->
          case get_in(opts, [:routes, host]) do
            %{
              address: address,
              port: port,
              certfile: crt,
              keyfile: key,
              cacertfile: ca,
              profiles: profiles
            } = route
            when port in 1..65535 and is_map(profiles) ->
              if valid?(host) and Keyword.keys(opts) -- [:route, :routes] == [] and
                   map_size(route) == 6 and
                   Enum.all?(profiles, fn {k, v} ->
                     valid?(k) and k != "local-explicit" and is_binary(v) and
                       Regex.match?(~r/\A[0-9a-f]{64}\z/, v)
                   end) and
                   Enum.all?(
                     [address, crt, key, ca],
                     &(is_binary(&1) and byte_size(&1) > 0 and String.valid?(&1) and
                         not String.contains?(&1, <<0>>))
                   ),
                 do: {:ok, %__MODULE__{host: host, route: route}},
                 else: invalid()

            _ ->
              invalid()
          end

        _ ->
          invalid()
      end
    else
      _ -> invalid()
    end
  rescue
    _ -> invalid()
  end

  defp valid?(s),
    do:
      is_binary(s) and byte_size(s) in 1..256 and String.valid?(s) and
        not String.contains?(s, <<0>>)

  defp invalid, do: {:error, SubCore.Contract.Error.new(:invalid_spec, :route)}
end
