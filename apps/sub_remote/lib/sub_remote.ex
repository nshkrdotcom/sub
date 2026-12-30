defmodule SubRemote do
  @moduledoc "Authenticated profile execution. Use run/4 for Direct or pass a client to SubInd for Independent custody."
  use Boundary, type: :strict, deps: [SubCore, SubInd], exports: []
  @behaviour SubInd.Provider
  alias SubCore.Contract.Error

  @doc """
  Run an approved closed-stdin profile under connection-bound Direct custody.
  The host captures at most 64 KiB across both channels and terminates on
  overflow. Returns the same output and result structure as local Direct execution.
  A lost reply is uncertain. Never repeat a launch automatically.
  """
  @spec run(SubInd.Client.t(), <<_::128>>, binary(), [binary()]) ::
          {:ok, %{result: SubCore.Contract.Result.t(), stdout: binary(), stderr: binary()}}
          | {:error, Error.t()}
  def run(client, namespace, profile, args) do
    with {:ok, :agent} <- SubInd.Route.validate(client),
         true <- match?(<<_::128>>, namespace) and namespace != <<0::128>>,
         true <- valid_launch?(client, {:profile, profile}, args) do
      SubRemote.Agent.run(client, namespace, profile, args)
    else
      _ -> invalid()
    end
  end

  @doc false
  @impl true
  defdelegate execute(client, command, opts, deadline), to: SubRemote.Agent, as: :call
  @doc false
  @impl true
  defdelegate connect(anchor, claim, at, progress, owner), to: SubRemote.Agent, as: :attach
  @impl true
  def platform, do: nil
  @doc false
  @impl true
  def matches?(client, anchor),
    do: client.route.profiles[anchor.profile_id] == anchor.profile_sha256

  @impl true
  def valid_plan?(client, launch, args, opts, common) do
    keys = ~w(session_id deadline_ms drain_timeout_ms stdin stdout stderr output containment)a

    valid_launch?(client, launch, args) and remote_options?(opts) and
      Keyword.keys(opts) -- (common ++ keys) == []
  end

  defp remote_options?(opts) do
    out = opts[:output]

    (opts[:deadline_ms] in 1..86_400_000 or opts[:deadline_ms] == :infinity) and
      opts[:drain_timeout_ms] in 1..60_000 and
      opts[:containment] in [:strong, :root, :group] and
      Keyword.get(opts, :stdin, :pipe) in [:pipe, :closed] and
      Keyword.get(opts, :stdout, :capture) in [:capture, :discard] and
      Keyword.get(opts, :stderr, :capture) in [:capture, :discard] and
      remote_output?(out)
  end

  defp remote_output?(out) do
    is_map(out) and map_size(out) == 3 and out[:bytes] in 0..67_108_864 and
      out[:overflow] in [:drop_oldest, :block] and out[:retention_ms] in 1..60_000
  end

  defp valid_launch?(c, {:profile, name}, args) do
    Map.has_key?(c.route.profiles, name) and is_list(args) and length(args) <= 256 and
      Enum.all?(
        args,
        &(is_binary(&1) and byte_size(&1) <= 65_536 and String.valid?(&1) and
            not String.contains?(&1, <<0>>))
      )
  end

  defp valid_launch?(_, _, _), do: false

  @spec client(keyword()) :: {:ok, SubInd.Client.t()} | {:error, Error.t()}
  def client(opts) do
    with true <- Keyword.keyword?(opts),
         keys = Keyword.keys(opts),
         true <- keys == Enum.uniq(keys) and keys -- [:route, :routes] == [],
         {:agent, host} <- Keyword.get(opts, :route),
         true <- host?(host),
         routes when is_map(routes) <- Keyword.get(opts, :routes),
         route <- Map.get(routes, host),
         true <- route?(route) do
      {:ok, %SubInd.Client{host: host, route: route, provider: __MODULE__}}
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
