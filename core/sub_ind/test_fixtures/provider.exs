defmodule SubInd.TestProviderBinding do
  @moduledoc false
  import ExUnit.Assertions
  alias SubCore.Contract.Error
  alias SubInd.Client
  @trusted :"Elixir.SubIndLocal.Provider"

  # This VM has only the controller and its dependencies on the code path.
  # Install an intentionally incomplete trusted-name module only in this peer;
  # no suite-wide module, configuration or provider implementation is changed.
  def missing_callback(missing) when missing in [:execute, :connect, :platform] do
    refute Code.ensure_loaded?(@trusted)
    client = %Client{host: "local", route: :local, provider: @trusted}
    unavailable!(client)

    execute =
      quote do
        def execute(_, _, _, _), do: raise("incomplete provider was dispatched")
      end

    connect =
      quote do
        def connect(_, _, _, _, _), do: raise("incomplete provider was dispatched")
      end

    platform =
      quote do
        def platform, do: raise("incomplete provider was dispatched")
      end

    definitions = [execute: execute, connect: connect, platform: platform]
    definitions = Keyword.delete(definitions, missing) |> Keyword.values()
    body = {:__block__, [], definitions}
    {:module, @trusted, _, _} = Module.create(@trusted, body, Macro.Env.location(__ENV__))
    assert Code.ensure_loaded?(@trusted)
    refute function_exported?(@trusted, missing, %{execute: 4, connect: 5, platform: 0}[missing])
    unavailable!(client)
    :ok
  end

  defp unavailable!(client) do
    before = SubInd.local_admission()
    assert :ets.tab2list(:sub_ind_pending_starts) == []

    for result <- [
          SubInd.capabilities(client, <<1::128>>),
          SubInd.submit(client, {:capabilities, <<1::128>>}, [])
        ] do
      assert {:error, %Error{code: :unsupported_capability, stage: :route, retry: :never}} =
               result
    end

    assert SubInd.local_admission() == before
    assert :ets.tab2list(:sub_ind_pending_starts) == []
  end
end
