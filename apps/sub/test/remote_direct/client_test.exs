defmodule SubRemoteTest do
  use ExUnit.Case, async: true

  test "Direct needs no Independent provider and rejects an unpinned command before connecting" do
    refute File.read!(Path.expand("../../lib/sub_remote.ex", __DIR__)) =~ "SubInd"

    route = %{
      address: "localhost",
      port: 1,
      data_address: "localhost",
      data_port: 2,
      server_name: "host",
      certfile: Path.expand("certificate"),
      keyfile: Path.expand("secret"),
      cacertfile: Path.expand("ca"),
      profiles: %{}
    }

    {:ok, client} = SubRemote.client(route: {:agent, "host"}, routes: %{"host" => route})
    refute inspect(client) =~ "secret"
    assert {:error, %{code: :invalid_spec}} = SubRemote.run(client, <<1::128>>, "unlisted", [])
  end
end
