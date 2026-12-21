ExUnit.start()

defmodule SubInd.Isolated do
  @moduledoc false
  @support for file <-
                 ~w(direct_signals.exs marker.exs signals.exs fixture.exs records.exs mutation_recovery.exs),
               {module, beam} <-
                 Code.require_file(
                   case file do
                     "direct_signals.exs" -> "../../../apps/sub/test_fixtures/signals.exs"
                     "mutation_recovery.exs" -> "../test_fixtures/" <> file
                     _ -> "../../../apps/sub_ind/test_fixtures/" <> file
                   end,
                   __DIR__
                 ),
               do: {module, String.to_charlist(file), beam}

  # Destructive VM tests need a real OS process and its exit status. Share
  # the exact same compiled fixtures as the :peer cases, once per suite.
  def install_support! do
    dir = SubInd.TestFixture.private_dir!(:installation)

    for {module, _, beam} <- @support do
      File.write!(Path.join(dir, Atom.to_string(module) <> ".beam"), beam, [:exclusive])
    end

    :persistent_term.put({__MODULE__, :ebin}, dir)
  end

  defp support_paths do
    for app <- [:elixir, :logger, :ex_unit, :telemetry, :sub_core, :sub],
        do: :filename.join(:code.lib_dir(app), ~c"ebin")
  end

  def run_vm(phase, ns, dir, outcome \\ :normal) do
    paths =
      Enum.map(
        [:filename.join(:code.lib_dir(:sub_ind), ~c"ebin") | support_paths()],
        &List.to_string/1
      )

    support = :persistent_term.get({__MODULE__, :ebin})

    args =
      ["-noshell", "-noinput", "+S", "2:2", "+SDio", "1", "-pa", support | paths] ++
        [
          "-s",
          "Elixir.SubInd.TestMutationRecovery",
          "main",
          "-extra",
          phase,
          ns,
          dir,
          Path.expand(SubInd.TestFixture.path()),
          Path.expand(to_string(:code.priv_dir(:sub_ind)))
        ]

    {output, status} =
      System.cmd(System.find_executable("erl") || raise("erl missing"), args,
        stderr_to_stdout: true
      )

    expected_success? = outcome == :normal

    if expected_success? != (status == 0) do
      raise "#{phase} VM exited with status #{status}, expected #{outcome}\n#{output}"
    end

    if SubInd.TestFixture.evidence?(), do: IO.write(output)
    :ok
  end
end

SubInd.TestFixture.configure_placement!()
SubInd.Isolated.install_support!()
