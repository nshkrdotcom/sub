defmodule SubCore.BootstrapTest do
  use ExUnit.Case, async: true
  alias SubCore.Parameters

  defp context(windows \\ false) do
    %{cwd: if(windows, do: "C:/", else: "/"), env: %{}, windows: windows}
  end

  defp native(opts, ctx \\ context()) do
    exe = if ctx.windows, do: "C:/fixture.exe", else: "/fixture"
    Parameters.native(exe, [], opts, ctx)
  end

  test "the same canonical representation admits zero, opaque and maximum records" do
    for bytes <- [nil, <<>>, <<0, 255, 0, 254>>, :binary.copy(<<1>>, 4096)] do
      assert {:ok, value, digest, encoded} = native(bootstrap: bytes)
      expected = if is_nil(bytes), do: nil, else: %{bytes_hex: Base.encode16(bytes, case: :lower)}
      assert value.bootstrap == expected
      assert digest == Base.encode16(:crypto.hash(:sha256, encoded), case: :lower)
      refute String.contains?(encoded, "SUB_BOOTSTRAP_")
    end

    assert {:error, _} = native(bootstrap: :binary.copy(<<1>>, 4097))
    assert {:error, _} = native(bootstrap: %{bytes_hex: "00"})
    assert {:error, _} = native(deadline_ms: 86_400_001)
  end

  test "resolved environment cannot override bootstrap locators" do
    for windows <- [false, true], name <- ["SUB_BOOTSTRAP_FD", "SUB_BOOTSTRAP_HANDLE"] do
      ctx = context(windows)
      assert {:error, _} = native([env: %{name => "7"}], ctx)
      assert {:error, _} = native([], %{ctx | env: %{name => "7"}})

      if windows do
        assert {:error, _} = native([env: %{String.downcase(name) => "7"}], ctx)
      end
    end
  end

  test "aggregate START bound includes expanded hex and rejects before admission" do
    assert {:error, _} =
             native(
               env: %{"LARGE" => String.duplicate("x", 245_504)},
               bootstrap: :binary.copy(<<1>>, 4096)
             )
  end
end
