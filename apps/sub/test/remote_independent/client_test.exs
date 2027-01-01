defmodule SubInd.ClientTest do
  use ExUnit.Case, async: true
  alias SubCore.Contract.Error
  alias SubInd.Client

  # A complete-looking untrusted implementation must never be invoked.
  def execute(_, _, _, _), do: raise("untrusted provider invoked")
  def connect(_, _, _, _, _), do: raise("untrusted provider invoked")
  def platform, do: raise("untrusted provider invoked")

  test "the controller constructor requires one explicit authenticated agent route" do
    route = route()

    assert {:ok, %Client{host: "worker", route: ^route, provider: SubIndRemote} = client} =
             SubIndRemote.client(route: {:agent, "worker"}, routes: %{"worker" => route})

    assert inspect(client) =~ "worker"
    refute inspect(client) =~ "private"

    for opts <- [
          [],
          [route: :local],
          [host_id: "worker"],
          [provider: nil],
          [route: {:agent, "worker"}, routes: %{"worker" => route}, provider: nil],
          [route: {:agent, "worker"}, route: {:agent, "worker"}, routes: %{"worker" => route}],
          nil,
          [:route]
        ] do
      assert {:error, %Error{code: :invalid_spec, stage: :route}} = SubIndRemote.client(opts)
    end
  end

  test "unbound local clients fail synchronously before either admission path" do
    for provider <- [nil, __MODULE__, :missing_local_provider] do
      client = %Client{host: "local", route: :local, provider: provider}

      assert {:error, %Error{code: :unsupported_capability, stage: :route, retry: :never}} =
               SubInd.capabilities(client, <<1::128>>)

      assert {:error, %Error{code: :unsupported_capability, stage: :route, retry: :never}} =
               SubInd.submit(client, {:capabilities, <<1::128>>}, [])
    end
  end

  test "remote routes cannot carry local dispatch authority" do
    client = %Client{host: "worker", route: route(), provider: :"Elixir.SubInd.Local.Provider"}

    assert {:error, %Error{code: :invalid_spec, stage: :route}} =
             SubInd.capabilities(client, <<1::128>>)

    assert {:error, %Error{code: :invalid_spec, stage: :route}} =
             SubInd.submit(client, {:capabilities, <<1::128>>}, [])
  end

  defp route do
    %{
      address: "127.0.0.1",
      port: 19_431,
      data_address: "127.0.0.1",
      data_port: 19_432,
      server_name: "worker",
      certfile: Path.expand("absent/client.pem", __DIR__),
      keyfile: Path.expand("absent/client.key", __DIR__),
      cacertfile: Path.expand("absent/ca.pem", __DIR__),
      profiles: %{"worker" => String.duplicate("a", 64)}
    }
  end
end
