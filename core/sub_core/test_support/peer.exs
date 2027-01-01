Code.require_file("isolated.exs", __DIR__)

defmodule SubTest.Peer do
  @moduledoc false
  @app Mix.Project.config()[:app]
  @fixture (case @app do
              :sub -> Sub.TestFixture
              :sub_ind_core -> nil
            end)
  @support SubTest.Isolated.fixtures(
             @app,
             case @app do
               :sub ->
                 ~w(direct/native_installation.exs direct/ledger.exs direct/isolated.exs independent/isolated.exs)

               :sub_ind_core ->
                 ~w(ledger.exs provider.exs)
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
        :sub -> [:sub_host, :sub_agent, :sub_ind_core]
        _ -> []
      end

    extra_paths =
      for dir <- SubTest.Isolated.paths(dependencies),
          Path.basename(Path.dirname(to_string(dir))) != Atom.to_string(@app),
          do: dir

    args_path =
      [~c"-pa", String.to_charlist(Path.join(app, "ebin")) | extra_paths]

    {:ok, peer, _} =
      :peer.start_link(%{connection: :standard_io, args: [~c"+S", ~c"2:2" | args_path]})

    try do
      {:ok, _} = :peer.call(peer, :application, :ensure_all_started, [@app])

      if @app in [:sub, :sub_ind_core],
        do: :ok = :peer.call(peer, SubInd.Runtime, :ensure_started, [])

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
      source_priv = if installation == :private, do: Path.join(source, "priv"), else: installation
      copy_plain!(source_priv, priv)
      manifests = Path.wildcard(Path.join(source_priv, "installed-*.json")) |> Enum.sort()
      if manifests == [], do: raise("no installed-*.json manifests found in #{source_priv}")
      store = Path.join(root, "original-native-store-copy")
      File.mkdir!(store)

      versions =
        for manifest_path <- manifests do
          receipt = JSON.decode!(File.read!(manifest_path))
          "sub.native-installed/2" = receipt["schema"]
          version = receipt["family_version"]
          {:ok, selected} = SubCore.Host.Artifact.verify(source_priv, version, receipt["product"])
          true = selected.sha256 == receipt["sha256"]

          destination =
            Path.join([
              store,
              version,
              receipt["target"],
              selected.sha256,
              Path.basename(selected.path)
            ])

          File.mkdir_p!(Path.dirname(destination))
          copy_plain!(selected.path, destination)
          copied = %{receipt | "store_kind" => "absolute", "store_root" => store}
          File.write!(Path.join(priv, Path.basename(manifest_path)), JSON.encode!(copied))
          {:ok, verified} = SubCore.Host.Artifact.verify(priv, version, receipt["product"])
          true = verified.path == destination and verified.sha256 == selected.sha256
          version
        end

      [version] = Enum.uniq(versions)

      if installation != :private do
        appfile = Path.join(app, "ebin/#{@app}.app")
        {:ok, [{:application, @app, attrs}]} = :file.consult(String.to_charlist(appfile))
        attrs = Keyword.put(attrs, :vsn, String.to_charlist(version))
        File.write!(appfile, :io_lib.format(~c"~p.~n", [{:application, @app, attrs}]))
      end

      app
    end

    # The fixture can mutate its private selected bytes/receipts without ever
    # changing the original operational store used by other live sessions.
    defp copy_plain!(source, destination) do
      case File.lstat!(source) do
        %File.Stat{type: :directory} ->
          File.mkdir_p!(destination)

          for name <- File.ls!(source),
              do: copy_plain!(Path.join(source, name), Path.join(destination, name))

        %File.Stat{type: :regular, mode: mode} ->
          File.cp!(source, destination)
          File.chmod!(destination, Bitwise.band(mode, 0o777))

        _ ->
          raise "private installed fixture refuses linked/nonregular source"
      end
    end
  else
    defp private_installation(_, _), do: raise("controller has no local installation")
  end
end
