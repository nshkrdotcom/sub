Code.require_file("../../../../../build_support/foundation.exs", __DIR__)

defmodule Sub.FoundationProducerTest do
  use ExUnit.Case, async: true
  alias SubBuild.Foundation
  alias SubBuild.Foundation.Source

  test "duplicate-key JSON does not change an admitted host or source commitment" do
    assert Source.decode!(~s({"schema":"one","nested":{"x":1}}))["schema"] == "one"
    assert_raise MatchError, fn -> Source.decode!(~s({"schema":"one","schema":"two"})) end
    assert_raise MatchError, fn -> Source.decode!(~s({"nested":{"x":1,"x":2}})) end
  end

  test "compiled liveness and dynamic code effects cannot hide behind BIF lowering" do
    effects = [{:erlang, :is_process_alive, 1}, {:erlang, :process_info, 2},
      {:erlang, :system_info, 1}, {:erlang, :read_timer, 1}, {Code, :eval_quoted, 1},
      {:code, :load_binary, 3}]
    assert SubBuild.Foundation.BeamPolicy.forbidden(effects) == effects
    assert SubBuild.Foundation.BeamPolicy.forbidden([{:erlang, :byte_size, 1},
      {Code, :string_to_quoted, 2}, {:crypto, :hash, 2}]) == []
    assert SubBuild.Foundation.BeamPolicy.receive?([{:function, 1, :f, 0, [{:receive, 2, []}]}])
    refute SubBuild.Foundation.BeamPolicy.receive?([{:atom, 1, :receive}])
  end

  test "native machine evidence refuses cross execution and WSL" do
    linux = %{"os" => "linux", "kernel" => "x86_64", "elf_machine" => 62,
      "elf_class" => 2, "elf_endian" => 1, "wsl" => false,
      "beam_architecture" => "x86_64-pc-linux-gnu"}
    assert Foundation.classify_native!(linux) == "x86_64-unknown-linux-gnu"
    arm = %{linux | "kernel" => "aarch64", "elf_machine" => 183,
      "beam_architecture" => "aarch64-unknown-linux-gnu"}
    assert Foundation.classify_native!(arm) == "aarch64-unknown-linux-gnu"
    assert_raise ArgumentError, fn -> Foundation.classify_native!(%{linux | "wsl" => true}) end
    assert_raise ArgumentError, fn -> Foundation.classify_native!(%{linux | "elf_machine" => 183}) end
    assert_raise MatchError, fn -> Foundation.classify_native!(%{linux | "beam_architecture" => "aarch64-linux-gnu"}) end
    assert Foundation.classify_native!(%{"os" => "windows", "process_machine" => 0, "native_machine" => 0xAA64}) == "aarch64-pc-windows-msvc"
    assert_raise ArgumentError, fn -> Foundation.classify_native!(%{"os" => "windows", "process_machine" => 0x8664, "native_machine" => 0xAA64}) end
  end

  test "canonical identity includes Git normalized mode and exact content" do
    entry = %{"path" => "a.ex", "type" => "file", "mode" => "0o644",
      "bytes" => 1, "sha256" => Source.sha("x")}
    assert Source.entries!([entry]) == [entry]
    assert Source.hash([entry]) == Source.sha("a.ex\t0o644\t" <> Source.sha("x") <> "\n")
    executable = %{entry | "mode" => "0o755"}
    refute Source.hash([entry]) == Source.hash([executable])
    assert Source.compare!([entry], [executable], :windows)
    assert_raise MatchError, fn -> Source.compare!([entry], [executable], :posix) end
    changed = %{entry | "sha256" => Source.sha("y")}
    assert_raise MatchError, fn -> Source.compare!([entry], [changed], :windows) end
  end

  test "complete inventory refuses case collisions and directory file aliases" do
    entry = %{"path" => "A/x", "type" => "file", "mode" => "0o644",
      "bytes" => 1, "sha256" => Source.sha("x")}
    for bad <- ["a/y", "A", "../x", "NUL", ".git/config", "a:stream", "a\\b"] do
      entries = [entry, %{entry | "path" => bad}] |> Enum.sort_by(& &1["path"])
      assert_raise MatchError, fn -> Source.entries!(entries) end
    end
    assert_raise MatchError, fn -> Source.entries!([entry, entry]) end
  end

  test "manifest verifier rejects invented baseline and incomplete delta" do
    entry = %{"path" => "x", "type" => "file", "mode" => "0o644",
      "bytes" => 1, "sha256" => Source.sha("x")}
    document = %{"schema" => "snake.foundation.source/1", "repository" => "sub",
      "baseline_head" => "741bcfb75e3ecea2c9123eb74440445cea1d0cdf",
      "baseline_source_sha256" => Source.hash([entry]), "target_source_sha256" => Source.hash([entry]),
      "baseline" => [entry], "target" => [entry], "delta" => []}
    assert_raise MatchError, fn -> Source.manifest!(document, "sub") end
  end
end
