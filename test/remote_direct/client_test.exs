defmodule SubRemoteTest do
  use ExUnit.Case, async: true

  test "SubRemote boundary omits Independent modules and rejects an unpinned command before connecting" do
    [%{opts: opts}] = Keyword.get(SubRemote.module_info(:attributes), Boundary, [])
    refute SubInd in Keyword.get(opts, :deps, [])

    route = %{
      address: "localhost",
      port: 1,
      certfile: "certificate",
      keyfile: "secret",
      cacertfile: "ca",
      profiles: %{}
    }

    {:ok, client} = SubRemote.client(route: {:agent, "host"}, routes: %{"host" => route})
    refute inspect(client) =~ "secret"
    assert {:error, %{code: :invalid_spec}} = SubRemote.run(client, <<1::128>>, "unlisted", [])
  end
end
