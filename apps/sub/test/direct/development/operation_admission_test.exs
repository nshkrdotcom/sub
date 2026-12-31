Code.require_file("../../../../../build_support/operation.exs", __DIR__)

defmodule Sub.OperationAdmissionTest do
  use ExUnit.Case, async: true
  alias SubBuild.Operation
  alias Mix.Tasks.Compile.SubNative.Command
  alias Mix.Tasks.Compile.SubNative.Command.Lane, as: CommandLane
  @source Path.expand("../../../../../build_support/operation.exs", __DIR__)

  defp directory do
    path = Path.join(System.tmp_dir!(), "sub-operation-" <> Base.encode16(:crypto.strong_rand_bytes(16), case: :lower))
    File.mkdir!(path)
    on_exit(fn ->
      # A failed fixture must not erase original receipts while an acquired
      # command still owns native resources. Unresolved suites retain the path.
      if CommandLane.snapshot().outstanding == 0, do: File.rm_rf!(path)
    end)
    path
  end

  test "a completed original operation releases admission only after its retirement check" do
    root = directory()
    active = Path.join(root, "fixture/active/lease.json")
    observer = self()
    task = Task.async(fn ->
      Operation.with_admission!(root, "fixture", "held retirement", fn -> :copied_result end, fn ->
        send(observer, {:retirement_entered, self()})
        receive do :original_retired -> :ok end
      end)
    end)
    assert_receive {:retirement_entered, worker}, 1000
    original = File.read!(active)
    assert_raise ArgumentError, fn ->
      Operation.with_admission!(root, "fixture", "replacement", fn -> flunk("replacement admitted") end, fn -> :ok end)
    end
    assert File.read!(active) == original
    send(worker, :original_retired)
    assert Task.await(task) == :copied_result
    refute File.exists?(Path.dirname(active))
    assert :next == Operation.with_admission!(root, "fixture", "successor", fn -> :next end, fn -> :ok end)
  end

  test "a lost original VM retains actual filesystem admission against a new VM" do
    root = directory()
    {:ok, listener} = :gen_tcp.listen(0, [:binary, active: false, ip: {127, 0, 0, 1}, reuseaddr: false])
    {:ok, {{127, 0, 0, 1}, port}} = :inet.sockname(listener)
    first = Task.async(fn ->
      child(root, "original", """
      Operation.with_admission!(#{inspect(root)}, "fixture", "original", fn ->
        {:ok, peer} = :gen_tcp.connect({127,0,0,1}, #{port}, [:binary, active: false], 5_000)
        :ok = :gen_tcp.send(peer, "ORIGINAL_ENTERED")
        {:ok, "E"} = :gen_tcp.recv(peer, 1, 10_000)
        :gen_tcp.close(peer)
        System.halt(23)
      end, fn -> :ok end)
      """)
    end)
    {:ok, peer} = :gen_tcp.accept(listener, 5000)
    :gen_tcp.close(listener)
    on_exit(fn -> :gen_tcp.send(peer, "E"); :gen_tcp.close(peer) end)
    assert {:ok, "ORIGINAL_ENTERED"} = :gen_tcp.recv(peer, 16, 5000)
    original = File.read!(Path.join(root, "fixture/active/lease.json"))
    assert :ok = :gen_tcp.send(peer, "E")
    assert {:failed, _} = Task.await(first, 10_000)
    [path] = Path.wildcard(Path.join(root, "original-commands/*.owner-down.json"))
    receipt = path |> File.read!() |> JSON.decode!()
    assert receipt["exit_status"] == 23 and receipt["root_exit_observed"] and receipt["output_complete"] and
      receipt["owner_down_observed"] and receipt["native_retirement_verified"]
    # A new VM has neither ETS nor persistent_term from the original one.
    # The actual exclusive directory still refuses it before its effect.
    {:ok, output, receipt} = child(root, "successor", """
    try do
      Operation.with_admission!(#{inspect(root)}, "fixture", "successor", fn ->
        IO.puts("UNEXPECTED_EFFECT")
      end, fn -> :ok end)
    rescue
      ArgumentError -> IO.puts("ORIGINAL_ADMISSION_RETAINED")
    end
    """)
    assert String.trim(output) == "ORIGINAL_ADMISSION_RETAINED"
    assert receipt.exit_status == 0 and receipt.owner_down_observed and receipt.native_retirement_verified
    assert File.read!(Path.join(root, "fixture/active/lease.json")) == original
  end

  test "failed retirement and an incomplete original publication never become stale leases" do
    root = directory()
    assert_raise ArgumentError, fn ->
      Operation.with_admission!(root, "fixture", "unresolved", fn -> :result end,
        fn -> raise ArgumentError, "original root still owns handles" end)
    end
    assert File.regular?(Path.join(root, "fixture/active/lease.json"))
    File.mkdir_p!(Path.join(root, "incomplete/active"))
    for scope <- ["fixture", "incomplete"] do
      assert_raise ArgumentError, fn ->
        Operation.with_admission!(root, scope, "successor", fn -> flunk("effect admitted") end, fn -> :ok end)
      end
    end
  end

  test "Linux account selection rejects ambiguous identities and never accepts an environment home" do
    status = "Name:\tbeam.smp\nUid:\t1000\t1000\t1000\t1000\n"
    passwd = "fixture:x:1000:1000:Fixture:/approved/account:/bin/sh\n"
    assert Operation.linux_admission_root!(status, passwd) ==
      "/approved/account/.snake-foundation/qualification-admission"
    for {changed_status, changed_passwd} <- [
      {"Uid:\t1000\t0\t1000\t1000\n", passwd},
      {status <> "Uid:\t1000\t1000\t1000\t1000\n", passwd},
      {status, passwd <> passwd}, {status, String.replace(passwd, "/approved/account", "relative")},
      {status, "different:x:1001:1001:Other:/different:/bin/sh\n"}
    ] do
      assert_raise ArgumentError, fn -> Operation.linux_admission_root!(changed_status, changed_passwd) end
    end
  end

  test "fresh VMs with different launcher homes observe the same actual admission authority" do
    root = directory()
    expected = "AUTHORITY=" <> Operation.admission_root!()
    # Only the child environment changes; this async suite never mutates the
    # parent VM's HOME/profile variables or the approved account authority.
    for suffix <- ["one", "two"] do
      home = Path.join(root, suffix)
      File.mkdir!(home)
      env = for key <- ~w(HOME USERPROFILE APPDATA LOCALAPPDATA XDG_STATE_HOME), do: {key, home}
      assert {:ok, output, receipt} = child(root, "identity-" <> suffix,
        "IO.puts(\"AUTHORITY=\" <> Operation.admission_root!())\n", env)
      assert String.trim(output) == expected
      assert receipt.exit_status == 0 and receipt.owner_down_observed and receipt.native_retirement_verified
    end
  end

  defp child(root, name, body, env \\ []) do
    executable = System.find_executable("elixir") || raise("actual Elixir host required")
    script = Path.join(root, name <> ".exs")
    prelude = "Code.require_file(" <> inspect(@source) <> ")\nalias SubBuild.Operation\n"
    File.write!(script,prelude <> body)
    {executable,args} = if match?({:win32,_},:os.type()) and String.downcase(Path.extname(executable)) in [".bat",".cmd"] do
      for value <- [executable,script], do: false = String.contains?(value,["\"","%","!","^","&","|","<",">","\r","\n"])
      quoted = "\"" <> Enum.map_join([executable,script]," ",&("\"" <> &1 <> "\"")) <> "\""
      {System.find_executable("cmd.exe") || raise("actual Windows launcher required"),["/D","/S","/C",quoted]}
    else
      {executable,[script]}
    end
    receipt = Command.run(executable,args,cd: root,env: env,audit: Path.join(root,name <> "-commands"),timeout: 20_000)
    if receipt.state == "exited" and receipt.exit_status == 0 and receipt.native_retirement_verified,
      do: {:ok,receipt.output,receipt},else: {:failed,receipt}
  end
end
