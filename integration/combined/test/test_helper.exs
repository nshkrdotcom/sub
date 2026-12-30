ExUnit.start(exclude: [:slow, :measurement, :network])
Code.require_file("../../../core/sub_core/test_support/isolated.exs", __DIR__)

defmodule SubInd.Isolated do
  @moduledoc false
  @support SubTest.Isolated.fixtures(:sub_ind_local, [
             Path.expand("../test_fixtures/mutation_recovery.exs", __DIR__)
           ])

  # Destructive VM tests need a real OS process and its exit status. Share
  # the exact same compiled fixtures as the :peer cases, once per suite.
  def install_support! do
    dir = SubIndLocal.TestFixture.private_dir!(:installation)

    for {module, _, beam} <- @support do
      File.write!(Path.join(dir, Atom.to_string(module) <> ".beam"), beam, [:exclusive])
    end

    :persistent_term.put({__MODULE__, :ebin}, dir)
  end

  def run_vm(phase, ns, dir, outcome \\ :normal) do
    paths =
      Enum.map(SubTest.Isolated.paths([:sub_ind_local, :sub, :sub_remote]), &List.to_string/1)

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
          Path.expand(SubIndLocal.TestFixture.path()),
          Path.expand(to_string(:code.priv_dir(:sub_ind_local)))
        ]

    {output, status} =
      System.cmd(System.find_executable("erl") || raise("erl missing"), args,
        stderr_to_stdout: true
      )

    expected_success? = outcome == :normal

    if expected_success? != (status == 0) do
      raise "#{phase} VM exited with status #{status}, expected #{outcome}\n#{output}"
    end

    if SubIndLocal.TestFixture.evidence?(), do: IO.write(output)
    :ok
  end
end

SubIndLocal.TestFixture.configure_placement!()
SubInd.Isolated.install_support!()
