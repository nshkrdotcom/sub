defmodule SubInd.TestProviderBinding do
  @moduledoc false
  import ExUnit.Assertions
  alias SubCore.Contract.Error
  alias SubInd.Client
  @trusted :"Elixir.SubInd.Local.Provider"

  # This VM has only the controller and its dependencies on the code path.
  # Install an intentionally incomplete trusted-name module only in this peer;
  # no suite-wide module, configuration or provider implementation is changed.
  def missing_callback(missing) do
    refute Code.ensure_loaded?(@trusted)
    client = %Client{host: "local", route: :local, provider: @trusted}
    unavailable!(client)

    definitions =
      for {name, arity} <- SubInd.Provider.behaviour_info(:callbacks), name != missing do
        args = List.duplicate({:_, [], nil}, arity)

        quote do
          def unquote(name)(unquote_splicing(args)),
            do: raise("incomplete provider was dispatched")
        end
      end

    body = {:__block__, [], definitions}
    {:module, @trusted, _, _} = Module.create(@trusted, body, Macro.Env.location(__ENV__))
    assert Code.ensure_loaded?(@trusted)

    refute function_exported?(
             @trusted,
             missing,
             SubInd.Provider.behaviour_info(:callbacks)[missing]
           )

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
