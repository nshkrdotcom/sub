Code.require_file("../../../scripts/qualification.exs", __DIR__)

defmodule SubCore.SourceProjectionTest do
  use ExUnit.Case, async: true
  alias SubBuild.Qualification

  test "source projection uses the current worktree without changing its index" do
    dir =
      Path.join(
        System.tmp_dir!(),
        "sub-projection-" <> Base.encode16(:crypto.strong_rand_bytes(16), case: :lower)
      )

    File.mkdir!(dir)
    on_exit(fn -> File.rm_rf!(dir) end)
    root = Path.join(dir, "checkout")
    output = Path.join(dir, "projection")
    File.mkdir_p!(Path.join(root, "project"))
    git!(root, ["init", "--quiet"])
    File.write!(Path.join(root, ".gitignore"), "project/ignored.ex\n")
    File.write!(Path.join(root, "project/kept.ex"), "original\n")
    File.write!(Path.join(root, "project/deleted.ex"), "removed\n")
    git!(root, ["add", "--", ".gitignore", "project"])
    index = File.read!(Path.join(root, ".git/index"))
    File.write!(Path.join(root, "project/kept.ex"), "corrected\n")
    File.write!(Path.join(root, "project/new.ex"), "new source\n")
    File.write!(Path.join(root, "project/ignored.ex"), "local artifact\n")
    File.rm!(Path.join(root, "project/deleted.ex"))

    assert :ok = Qualification.copy_sources!(root, output, ["project", "project/kept.ex"])
    assert File.read!(Path.join(output, "project/kept.ex")) == "corrected\n"
    assert File.read!(Path.join(output, "project/new.ex")) == "new source\n"
    refute File.exists?(Path.join(output, "project/deleted.ex"))
    refute File.exists?(Path.join(output, "project/ignored.ex"))
    assert Enum.sort(File.ls!(Path.join(output, "project"))) == ["kept.ex", "new.ex"]
    assert File.read!(Path.join(root, ".git/index")) == index

    if match?({:unix, _}, :os.type()) do
      File.ln_s!("kept.ex", Path.join(root, "project/link.ex"))

      assert_raise RuntimeError,
                   "source projection requires a regular file: project/link.ex",
                   fn ->
                     Qualification.copy_sources!(root, Path.join(dir, "unsupported"), ["project"])
                   end

      assert File.read!(Path.join(root, ".git/index")) == index
    end
  end

  defp git!(root, args) do
    assert {_, 0} =
             System.cmd("git", args,
               cd: root,
               env: [{"GIT_OPTIONAL_LOCKS", "0"}],
               stderr_to_stdout: true
             )
  end
end
