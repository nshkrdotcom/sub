# The negative uses the exact production quoted body in its own fixed generation.
# It may fence that generation without poisoning another async test's commands.
{negative_body, _} = Code.eval_file(Path.expand("../../../../../build_support/command.exs", __DIR__))
negative_body = Macro.prewalk(negative_body, fn
  {:__aliases__, metadata, [:Sub, :BuildCommandLane, :ProductionGeneration]} ->
    {:__aliases__, metadata, [:Sub, :BuildOutputLimitCommandGeneration]}
  node -> node
end)
Module.create(Sub.BuildOutputLimitCommand, negative_body, Macro.Env.location(__ENV__))

defmodule Sub.BuildCommandTest do
  use ExUnit.Case, async: true
  alias Mix.Tasks.Compile.SubNative.Command

  defp run(expression, extra \\ []) do
    root = Path.join(System.tmp_dir!(), "sub-command-" <> Integer.to_string(System.unique_integer([:positive, :monotonic])))
    File.mkdir!(root)
    retained = :atomics.new(1, signed: false)
    :atomics.put(retained, 1, 1)
    # An expected unresolved process still needs its original audit after the
    # test returns. Removing a temporary directory cannot discharge that debt.
    on_exit(fn -> if :atomics.get(retained, 1) == 0, do: File.rm_rf!(root) end)
    executable = System.find_executable("erl") || raise("actual OTP executable is required")
    {command, extra} = Keyword.pop(extra, :command, Command)
    result = command.run(executable, ["-noshell", "-noinput", "-eval", expression],
      Keyword.merge([cd: root, audit: root, timeout: 15_000, max_output: 65_536], extra))
    if result.root_exit_observed and result.output_complete and result.owner_down_observed,
      do: :atomics.put(retained, 1, 0)
    {result, root}
  end

  test "the owning command observes both output completion and actual root exit before success" do
    {result, root} = run(~s(io:put_chars(standard_io, <<"owned-output">>), io:put_chars(standard_error, <<"owned-error">>), halt(0).))
    assert result.state == "exited"
    assert result.exit_status == 0
    assert result.root_exit_observed
    assert result.output_complete
    assert result.owner_down_observed
    assert result.output =~ "owned-output"
    assert result.output =~ "owned-error"
    assert File.read!(result.output_path) == result.output
    final = Path.join(root, result.command_id <> ".final.json") |> File.read!() |> JSON.decode!()
    assert final["output_bytes"] == byte_size(result.output)
    assert final["descendant_cessation"] == "not_asserted"
  end

  test "a finite nonzero child is retained as failed execution, with real exit evidence" do
    {result, _root} = run(~s(io:put_chars(<<"failure-reached">>), halt(17).))
    assert result.state == "exited"
    assert result.exit_status == 17
    assert result.root_exit_observed and result.output_complete and result.owner_down_observed
    assert result.output == "failure-reached"
  end

  test "output pressure cannot create a passing command or claim cessation from Port closure" do
    {result, root} = run(~s(io:put_chars(binary:copy(<<"x">>, 65536)), halt(0).), max_output: 32, command: Sub.BuildOutputLimitCommand)
    assert result.state == "output_limit"
    assert byte_size(result.output) <= 32
    refute result.root_exit_observed
    assert result.cleanup =~ "unresolved_process"
    assert File.regular?(Path.join(root, result.command_id <> ".intent.json"))
    assert File.regular?(Path.join(root, result.command_id <> ".final.json"))
  end
end
