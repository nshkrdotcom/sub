# Load from integration/combined with iex -S mix and c("../../examples/all_four.exs").
defmodule AllFour do
  def run(local_ns, remote_ns, route, profile, args) do
    {:ok, local} = SubInd.Local.client()
    {:ok, remote} = SubIndRemote.client(route)
    {:ok, direct} = SubRemote.client(route)

    {:ok, here} =
      Sub.run(System.find_executable("git"), ["--version"],
        timeout: 5_000,
        max_input_bytes: 0,
        max_output_bytes: 8192
      )

    {:ok, there} = SubRemote.run(direct, remote_ns, profile, args)

    for {client, ns} <- [{local, local_ns}, {remote, remote_ns}] do
      {:ok, %{"recoverable" => true}} = SubInd.capabilities(client, ns)
    end

    {here.result.root_exit, there.result.root_exit}
  end
end
