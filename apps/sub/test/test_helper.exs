ExUnit.start()

defmodule Sub.Isolated do
  @moduledoc false
  @support for file <-
                 ~w(marker.exs signals.exs fixture.exs records.exs mutation_recovery.exs isolated.exs),
               {module, beam} <- Code.require_file(file, Path.expand("../test_fixtures", __DIR__)),
               do: {module, String.to_charlist(file), beam}

  # Destructive VM tests need a real OS process and its exit status. Share
  # the exact same compiled fixtures as the :peer cases, once per suite.
  def install_support! do
    dir = Sub.TestFixture.private_dir!(:installation)

    for {module, _, beam} <- @support do
      File.write!(Path.join(dir, Atom.to_string(module) <> ".beam"), beam, [:exclusive])
    end

    :persistent_term.put({__MODULE__, :ebin}, dir)
  end

  defp support_paths do
    for app <- [:elixir, :logger, :ex_unit, :telemetry],
        do: :filename.join(:code.lib_dir(app), ~c"ebin")
  end

  def run_vm(phase, ns, dir, outcome \\ :normal) do
    paths =
      Enum.map(
        [:filename.join(:code.lib_dir(:sub), ~c"ebin") | support_paths()],
        &List.to_string/1
      )

    support = :persistent_term.get({__MODULE__, :ebin})

    args =
      ["-noshell", "-noinput", "+S", "2:2", "+SDio", "1", "-pa", support | paths] ++
        [
          "-s",
          "Elixir.Sub.TestMutationRecovery",
          "main",
          "-extra",
          phase,
          ns,
          dir,
          Path.expand(Sub.TestFixture.path()),
          Path.expand(to_string(:code.priv_dir(:sub)))
        ]

    {output, status} =
      System.cmd(System.find_executable("erl") || raise("erl missing"), args,
        stderr_to_stdout: true
      )

    expected_success? = outcome == :normal

    if expected_success? != (status == 0) do
      raise "#{phase} VM exited with status #{status}, expected #{outcome}\n#{output}"
    end

    if Sub.TestFixture.evidence?(), do: IO.write(output)
    :ok
  end

  # Tests that replace the installation, kill the namespace or suspend the
  # supervisor need a separate application and VM, even with unique session IDs.
  def run(module, operation, args, installation \\ nil) do
    root = Sub.TestFixture.private_dir!(:installation)
    app = Path.join(root, "sub")
    source = :code.lib_dir(:sub) |> to_string()
    File.mkdir!(app)
    File.cp_r!(Path.join(source, "ebin"), Path.join(app, "ebin"))
    priv = Path.join(app, "priv")
    File.mkdir_p!(Path.join(priv, "native"))
    source_priv = installation || Path.join(source, "priv")
    manifest_path = Path.join(source_priv, "installed-native.json")
    manifest = JSON.decode!(File.read!(manifest_path))
    name = manifest["name"]
    File.cp!(Path.join([source_priv, "native", name]), Path.join([priv, "native", name]))
    File.cp!(manifest_path, Path.join(priv, "installed-native.json"))

    if installation do
      appfile = Path.join(app, "ebin/sub.app")
      {:ok, [{:application, :sub, attrs}]} = :file.consult(String.to_charlist(appfile))
      attrs = Keyword.put(attrs, :vsn, String.to_charlist(manifest["package_version"]))
      File.write!(appfile, :io_lib.format(~c"~p.~n", [{:application, :sub, attrs}]))
    end

    args_path = [~c"-pa", String.to_charlist(Path.join(app, "ebin")) | support_paths()]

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
Sub.Isolated.install_support!()
