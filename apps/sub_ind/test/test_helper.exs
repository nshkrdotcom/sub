ExUnit.start(exclude: [:slow, :measurement, :network])

defmodule SubInd.Isolated do
  @moduledoc false
  @support for file <-
                 ~w(marker.exs signals.exs fixture.exs records.exs ledger.exs isolated.exs),
               {module, beam} <- Code.require_file(file, Path.expand("../test_fixtures", __DIR__)),
               do: {module, String.to_charlist(file), beam}

  defp support_paths do
    for app <- [:elixir, :logger, :ex_unit, :telemetry, :sub_core],
        do: :filename.join(:code.lib_dir(app), ~c"ebin")
  end

  # Tests that replace the installation, kill the namespace or suspend the
  # supervisor need a separate application and VM, even with unique session IDs.
  def run(module, operation, args, installation \\ :checkout) do
    source = :code.lib_dir(:sub_ind) |> to_string() |> Path.expand()

    app =
      if installation == :checkout, do: source, else: private_installation(source, installation)

    priv = Path.join(app, "priv")

    args_path = [~c"-pa", String.to_charlist(Path.join(app, "ebin")) | support_paths()]

    {:ok, peer, _} =
      :peer.start_link(%{connection: :standard_io, args: [~c"+S", ~c"2:2" | args_path]})

    try do
      {:ok, _} = :peer.call(peer, :application, :ensure_all_started, [:sub_ind])
      {:ok, _} = :peer.call(peer, :application, :ensure_all_started, [:ex_unit])
      ^priv = :peer.call(peer, :code, :priv_dir, [:sub_ind]) |> to_string() |> Path.expand()

      for {name, file, beam} <- @support do
        {:module, ^name} = :peer.call(peer, :code, :load_binary, [name, file, beam])
      end

      :peer.call(peer, module, operation, args, 55_000)
    after
      :peer.stop(peer)
    end
  end

  defp private_installation(source, installation) do
    root = SubInd.TestFixture.private_dir!(:installation)
    app = Path.join(root, "sub_ind")
    File.mkdir!(app)
    File.cp_r!(Path.join(source, "ebin"), Path.join(app, "ebin"))
    priv = Path.join(app, "priv")
    File.mkdir_p!(Path.join(priv, "native"))
    source_priv = if installation == :private, do: Path.join(source, "priv"), else: installation
    manifest_path = Path.join(source_priv, "installed-native.json")
    manifest = JSON.decode!(File.read!(manifest_path))
    name = manifest["name"]
    File.cp!(Path.join([source_priv, "native", name]), Path.join([priv, "native", name]))
    File.cp!(manifest_path, Path.join(priv, "installed-native.json"))

    if installation != :private do
      appfile = Path.join(app, "ebin/sub_ind.app")
      {:ok, [{:application, :sub_ind, attrs}]} = :file.consult(String.to_charlist(appfile))
      attrs = Keyword.put(attrs, :vsn, String.to_charlist(manifest["package_version"]))
      File.write!(appfile, :io_lib.format(~c"~p.~n", [{:application, :sub_ind, attrs}]))
    end

    app
  end
end

SubInd.TestFixture.configure_placement!()
