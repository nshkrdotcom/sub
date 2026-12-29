defmodule SubIndLocal do
  @moduledoc """
  Explicit local provider for Independent custody.

  Add `:sub_ind_local` to install the verified `subd_ind` helper. Construct a
  client here, then use the `SubInd` API for planning, attachment and recovery.
  Construction does not inspect artifacts, namespaces or native capabilities.
  """
  use Boundary,
    type: :strict,
    deps: [
      SubCore,
      SubCore.Context,
      SubCore.Host,
      SubInd,
      SubInd.Contract,
      SubInd.Core,
      SubInd.Transport
    ],
    exports: []

  alias SubCore.Contract.Error
  alias SubInd.Client

  @spec client(keyword()) :: {:ok, Client.t()} | {:error, Error.t()}
  def client(opts \\ []) do
    with true <- Keyword.keyword?(opts),
         keys = Keyword.keys(opts),
         true <- keys == Enum.uniq(keys) and keys -- [:host_id] == [],
         host = Keyword.get(opts, :host_id, Application.get_env(:sub_ind, :host_id, "local")),
         true <- Client.host?(host) do
      {:ok, %Client{host: host, route: :local, provider: SubIndLocal.Provider}}
    else
      _ -> {:error, Error.new(:invalid_spec, :route)}
    end
  rescue
    _ -> {:error, Error.new(:invalid_spec, :route)}
  end
end
