defmodule Sub.GuideTest do
  use ExUnit.Case, async: true

  test "the getting started examples run verbatim" do
    guide = File.read!(Path.expand("../../../guides/getting-started.md", __DIR__))

    [[command], [reduce], [capture], [stream], [session]] =
      Regex.scan(~r/```elixir\r?\n(.*?)```/s, guide, capture: :all_but_first)

    {{version, hash}, _} = Code.eval_string(command)
    assert String.starts_with?(version, "git version")
    assert String.trim(hash) =~ ~r/^[0-9a-f]{40,64}$/
    {{bytes, "", status}, _} = Code.eval_string(reduce)
    assert bytes == byte_size(version)
    assert status in [{:code, 0}, {:windows_code, 0}]
    {_, bindings} = Code.eval_string(capture)
    assert bindings[:result].root_exit in [{:code, 0}, {:windows_code, 0}]
    refute bindings[:rejected].root_exit in [{:code, 0}, {:windows_code, 0}]
    {{count, status}, _} = Code.eval_string(stream, git: bindings[:git])
    assert count > 65_536
    assert status in [{:code, 1}, {:windows_code, 1}]
    {{hash, status}, _} = Code.eval_string(session, git: bindings[:git])
    assert String.trim(hash) =~ ~r/^[0-9a-f]{40,64}$/
    assert status in [{:code, 0}, {:windows_code, 0}]
  end
end
