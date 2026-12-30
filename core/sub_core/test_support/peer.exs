Code.require_file("isolated.exs", __DIR__)

defmodule SubTest.Peer do
  @moduledoc false
  @app Mix.Project.config()[:app]
  @fixture (case @app do
              :sub -> Sub.TestFixture
              :sub_ind_core -> nil
              :sub_ind -> SubInd.Local.TestFixture
            end)
  @support SubTest.Isolated.fixtures(
             @app,
             case @app do
               :sub -> ~w(ledger.exs isolated.exs)
               :sub_ind_core -> ~w(ledger.exs provider.exs)
               :sub_ind -> ~w(isolated.exs)
             end
           )

  # Tests that replace the installation, kill the namespace or suspend the
  # supervisor need a separate application and VM, even with unique session IDs.
  def run(module, operation, args, installation \\ :checkout) do
    source = :code.lib_dir(@app) |> to_string() |> Path.expand()

    app =
      if installation == :checkout, do: source, else: private_installation(source, installation)

    priv = Path.join(app, "priv")

    dependencies =
      case @app do
        :sub -> [:sub_host]
        :sub_ind -> [:sub_host, :sub_ind_core]
        _ -> []
      end

    args_path =
      [~c"-pa", String.to_charlist(Path.join(app, "ebin")) | SubTest.Isolated.paths(dependencies)]

    {:ok, peer, _} =
      :peer.start_link(%{connection: :standard_io, args: [~c"+S", ~c"2:2" | args_path]})

    try do
      {:ok, _} = :peer.call(peer, :application, :ensure_all_started, [@app])
      if @app == :sub_ind_core, do: :ok = :peer.call(peer, SubInd.Runtime, :ensure_started, [])
      {:ok, _} = :peer.call(peer, :application, :ensure_all_started, [:ex_unit])
      ^priv = :peer.call(peer, :code, :priv_dir, [@app]) |> to_string() |> Path.expand()

      for {name, file, beam} <- @support do
        {:module, ^name} = :peer.call(peer, :code, :load_binary, [name, file, beam])
      end

      :peer.call(peer, module, operation, args, 55_000)
    after
      :peer.stop(peer)
    end
  end

  if @fixture do
    defp private_installation(source, installation) do
      fixture = @fixture
      root = fixture.private_dir!(:installation)
      app = Path.join(root, Atom.to_string(@app))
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
        appfile = Path.join(app, "ebin/#{@app}.app")
        {:ok, [{:application, @app, attrs}]} = :file.consult(String.to_charlist(appfile))
        attrs = Keyword.put(attrs, :vsn, String.to_charlist(manifest["package_version"]))
        File.write!(appfile, :io_lib.format(~c"~p.~n", [{:application, @app, attrs}]))
      end

      app
    end
  else
    defp private_installation(_, _), do: raise("controller has no local installation")
  end
end
