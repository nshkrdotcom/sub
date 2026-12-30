defmodule SubIndRemote do
  @moduledoc "Authenticated profile execution. Pass a client to SubInd for Independent custody."
  use Boundary, type: :strict, deps: [SubAgent, SubCore, SubInd], exports: []
  @behaviour SubInd.Provider

  @doc false
  @impl true
  defdelegate execute(client, command, opts, deadline), to: SubIndRemote.Agent, as: :call
  @doc false
  @impl true
  defdelegate connect(anchor, claim, at, progress, owner), to: SubIndRemote.Agent, as: :attach
  @impl true
  def platform, do: nil
  @doc false
  @impl true
  def matches?(client, anchor),
    do: client.route.profiles[anchor.profile_id] == anchor.profile_sha256

  @impl true
  def valid_plan?(client, launch, args, opts, common) do
    keys = ~w(session_id deadline_ms drain_timeout_ms stdin stdout stderr output containment)a

    SubAgent.valid_launch?(client, launch, args) and remote_options?(opts) and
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

  @spec client(keyword()) :: {:ok, SubInd.Client.t()} | {:error, SubCore.Contract.Error.t()}
  def client(opts) do
    with {:ok, c} <- SubAgent.client(opts),
         do: {:ok, %SubInd.Client{host: c.host, route: c.route, provider: __MODULE__}}
  end

  @doc false
  defdelegate route?(route), to: SubAgent
end
