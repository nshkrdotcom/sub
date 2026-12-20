ExUnit.start()

defmodule Sub.Isolated do
  @moduledoc false
  @support for file <-
                 ~w(marker.exs signals.exs fixture.exs records.exs isolated.exs),
               {module, beam} <- Code.require_file(file, Path.expand("../test_fixtures", __DIR__)),
               do: {module, String.to_charlist(file), beam}

  # Tests that replace the installation, kill the namespace or suspend the
  # supervisor need a separate application and VM, even with unique session IDs.
  def run(module, operation, args) do
    root = Sub.TestFixture.private_dir!(:installation)
    app = Path.join(root, "sub")
    source = :code.lib_dir(:sub) |> to_string()
    File.mkdir!(app)
    File.cp_r!(Path.join(source, "ebin"), Path.join(app, "ebin"))
    priv = Path.join(app, "priv")
    File.mkdir_p!(Path.join(priv, "native"))
    {:ok, %{path: helper}} = Sub.Transport.Artifacts.verified()
    File.cp!(helper, Path.join([priv, "native", Path.basename(helper)]))

    File.cp!(
      Path.join([source, "priv", "installed-native.json"]),
      Path.join(priv, "installed-native.json")
    )

    paths =
      Enum.map(
        [:elixir, :logger, :ex_unit, :telemetry],
        &:filename.join(:code.lib_dir(&1), ~c"ebin")
      )

    args_path = [~c"-pa", String.to_charlist(Path.join(app, "ebin")) | paths]

    {:ok, peer, _} =
      :peer.start_link(%{connection: :standard_io, args: [~c"+S", ~c"2:2" | args_path]})

    try do
      {:ok, _} = :peer.call(peer, :application, :ensure_all_started, [:sub])
      {:ok, _} = :peer.call(peer, :application, :ensure_all_started, [:ex_unit])
      ^priv = :peer.call(peer, :code, :priv_dir, [:sub]) |> to_string() |> Path.expand()

      for {name, file, beam} <- @support do
        {:module, ^name} = :peer.call(peer, :code, :load_binary, [name, file, beam])
      end

      :peer.call(peer, module, operation, args, 55_000)
    after
      :peer.stop(peer)
    end
  end
end

Sub.TestFixture.configure_placement!()
