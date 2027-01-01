defmodule SubIndRemote do
  @moduledoc "Authenticated profile execution. Pass a client to SubInd for Independent custody."
  use Boundary, type: :strict, deps: [SubAgent, SubCore, SubCore.Effects, SubInd], exports: []
  @behaviour SubInd.Provider
  alias SubCore.Contract.Error

  @doc false
  @impl true
  defdelegate execute(client, command, opts, deadline), to: SubIndRemote.Agent, as: :call
  @doc false
  @impl true
  defdelegate connect(anchor, claim, at, progress, owner), to: SubIndRemote.Agent, as: :attach
  @impl true
  def open_data(_anchor, offer, owner, grant, deadline) do
    if offer.deadline == deadline do
      SubCore.Effects.DataLane.start(SubAgent.DataTransport, %{
        owner: owner,
        grant: grant.id,
        binding: offer,
        observer: grant.observer,
        trace: grant.trace,
        client: grant.client
      })
    else
      {:error, Error.new(:invalid_spec, :data)}
    end
  end

  @impl true
  def close_data(%{actor: actor, grant: grant}), do: SubCore.Effects.DataLane.retire(actor, grant)
  @impl true
  def platform, do: nil
  @doc false
  @impl true
  def matches?(client, anchor),
    do: client.route.profiles[anchor.profile_id] == anchor.profile_sha256

  @impl true
  def valid_plan?(client, launch, args, opts, common) do
    keys =
      ~w(session_id deadline_ms drain_timeout_ms stdin stdout stderr output containment bootstrap required_capabilities)a

    SubAgent.valid_launch?(client, launch, args) and remote_options?(opts) and
      Keyword.keys(opts) -- (common ++ keys) == []
  end

  defp remote_options?(opts) do
    (opts[:deadline_ms] in 1..86_400_000 or opts[:deadline_ms] == :infinity) and
      opts[:drain_timeout_ms] in 1..60_000 and
      opts[:containment] in [:strong, :root, :group] and
      (is_nil(opts[:bootstrap]) or
         (is_binary(opts[:bootstrap]) and byte_size(opts[:bootstrap]) <= 4096)) and
      required?(Keyword.get(opts, :required_capabilities, [])) and
      match?(%{bytes: _, overflow: _, retention_ms: ms} when ms in 1..60_000, opts[:output]) and
      match?({:ok, _}, SubCore.Parameters.pipe_output(opts))
  end

  defp required?(items) when is_list(items) and length(items) <= 32,
    do:
      Enum.all?(items, fn
        {key, value} -> is_atom(key) and (is_atom(value) or is_binary(value) or is_integer(value))
        key -> is_atom(key)
      end)

  defp required?(_), do: false

  @spec client(keyword()) :: {:ok, SubInd.Client.t()} | {:error, SubCore.Contract.Error.t()}
  def client(opts) do
    with {:ok, c} <- SubAgent.client(opts),
         do: {:ok, %SubInd.Client{host: c.host, route: c.route, provider: __MODULE__}}
  end

  @doc false
  defdelegate route?(route), to: SubAgent
end
