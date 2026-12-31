# The negative uses the exact production quoted body in its own fixed generation.
# It may fence that generation without poisoning another async test's commands.
{negative_body, _} = Code.eval_file(Path.expand("../../../../../build_support/command.exs", __DIR__))
negative_body = Macro.prewalk(negative_body, fn
  {:__aliases__, metadata, [:Sub, :BuildCommandLane, :ProductionGeneration]} ->
    {:__aliases__, metadata, [:Sub, :BuildOutputLimitCommandGeneration]}
  node -> node
end)
Module.create(Sub.BuildOutputLimitCommand, negative_body, Macro.Env.location(__ENV__))
{registered_body, _} = Code.eval_file(Path.expand("../../../../../build_support/command.exs", __DIR__))
registered_body = Macro.prewalk(registered_body, fn
  {:__aliases__, metadata, [:Sub, :BuildCommandLane, :ProductionGeneration]} ->
    {:__aliases__, metadata, [:Sub, :BuildRegisteredChildCommandGeneration]}
  node -> node
end)
Module.create(Sub.BuildRegisteredChildCommand, registered_body, Macro.Env.location(__ENV__))
{scope_body, _} = Code.eval_file(Path.expand("../../../../../build_support/command.exs", __DIR__))
scope_body = Macro.prewalk(scope_body, fn
  {:__aliases__, metadata, [:Sub, :BuildCommandLane, :ProductionGeneration]} ->
    {:__aliases__, metadata, [:Sub, :BuildNativeScopeCommandGeneration]}
  node -> node
end)
Module.create(Sub.BuildNativeScopeCommand, scope_body, Macro.Env.location(__ENV__))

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

  test "output pressure returns failure while the original Port and process wait remain owned" do
    root = Path.join(System.tmp_dir!(), "sub-held-command-" <> Integer.to_string(System.unique_integer([:positive, :monotonic])))
    File.mkdir!(root)
    python = System.find_executable(if(match?({:win32, _}, :os.type()), do: "python.exe", else: "python3.13")) ||
      raise "actual Python3.13 required for original process barrier"
    program = "import sys; assert sys.version_info[:2] == (3,13); sys.stdout.buffer.write(b'x'*65536); sys.stdout.buffer.flush(); assert sys.stdin.buffer.read(1) == bytes([1])"
    result = Sub.BuildOutputLimitCommand.run(python, ["-I", "-B", "-c", program],
      cd: root, audit: root, timeout: 15_000, max_output: 32, observer: self())
    assert result.state == "output_limit"
    refute result.root_exit_observed or result.output_complete or result.owner_down_observed
    assert_receive {:sub_build_command, ref, :acquired, owner, pid}, 5000
    assert_receive {:sub_build_command, ^ref, :retiring, ^owner, ^pid}, 5000
    assert Process.alive?(owner)
    {:links, links} = Process.info(owner, :links)
    [original] = Enum.filter(links, &is_port/1)
    assert {:os_pid, ^pid} = Port.info(original, :os_pid)
    refute File.exists?(Path.join(root, result.command_id <> ".final.json"))
    # A fresh caller does not inherit the previous caller's process dictionary;
    # shared generation admission still refuses while this native root is held.
    retry = Task.async(fn ->
      try do
        Sub.BuildOutputLimitCommand.run(python, ["-I", "-B", "-c", "pass"],
          cd: root, audit: root, timeout: 5000)
        :unexpected_admission
      rescue
        _ in [ArgumentError, RuntimeError] -> :refused
      end
    end)
    assert Task.await(retry, 5000) == :refused
    assert Process.alive?(owner)
    monitor = Process.monitor(owner)
    assert Port.command(original, <<1>>, [:nosuspend])
    assert_receive {:DOWN, ^monitor, :process, ^owner, :normal}, 5000
    assert_receive {^ref, :result, late}, 5000
    assert late.state == "output_limit"
    assert late.root_exit_observed and late.output_complete and late.native_retirement_verified
    final = Path.join(root, result.command_id <> ".final.json") |> File.read!() |> JSON.decode!()
    assert final["root_exit_observed"] and final["output_complete"]
    assert final["exit_status"] == 0
    # The returned original result is immutable despite sufficient late proof.
    refute result.root_exit_observed or result.output_complete
    File.rm_rf!(root)
  end

  test "wrapper exit and EOF do not release the separately registered original child" do
    root = Path.join(System.tmp_dir!(),"sub-command-child-" <> Integer.to_string(System.unique_integer([:positive,:monotonic])))
    File.mkdir!(root)
    python = System.find_executable(if(match?({:win32,_},:os.type()),do: "python.exe",else: "python3.13")) ||
      raise "actual Python3.13 is required for the independent process barrier"
    watcher = Sub.TestFixture.path() |> Path.expand()
    bytes = File.read!(watcher)
    pin = %{"path" => watcher,"bytes" => byte_size(bytes),
      "sha256" => Base.encode16(:crypto.hash(:sha256,bytes),case: :lower)}
    {:ok,listener} = :gen_tcp.listen(0,[:binary,active: false,ip: {127,0,0,1},packet: 0])
    {:ok,{{127,0,0,1},port}} = :inet.sockname(listener)
    on_exit(fn -> :gen_tcp.close(listener) end)
    child = """
    import os,socket,sys
    assert sys.version_info[:2] == (3,13)
    nonce=os.environ.pop('SUB_BUILD_COMMAND_OWNER_NONCE')
    sys.stdout.write('SUB_BUILD_OWNER '+nonce+' '+str(os.getpid())+'\\n');sys.stdout.flush()
    assert sys.stdin.buffer.read(65)==(nonce+'\\n').encode('ascii')
    with socket.create_connection(('127.0.0.1',int(sys.argv[1])),timeout=15) as peer:
        peer.sendall(str(os.getpid()).encode('ascii')+b'\\n')
        assert peer.recv(1)==b'\\x01'
    """
    child_path = Path.join(root,"actual_child.py")
    File.write!(child_path,child,[:exclusive,:sync])
    wrapper = """
    import subprocess,sys,time
    assert sys.version_info[:2] == (3,13)
    child=subprocess.Popen([sys.executable,'-I','-B',sys.argv[1],sys.argv[2]],stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL)
    try:
        line=child.stdout.readline(256);assert line.endswith(b'\\n')
        sys.stdout.buffer.write(line);sys.stdout.buffer.flush()
        ack=sys.stdin.buffer.read(65);assert len(ack)==65
        child.stdin.write(ack);child.stdin.flush()
    except BaseException:
        try: child.kill()
        except BaseException: pass
        while True:
            try: child.wait();break
            except BaseException: time.sleep(0.025)
        raise
    # The command's separate native watcher owns the still-held child wait.
    """
    observer = self()
    task = Task.async(fn -> Sub.BuildRegisteredChildCommand.run(python,["-I","-B","-c",wrapper,child_path,Integer.to_string(port)],
      cd: root,audit: root,timeout: 20_000,max_output: 65_536,observer: observer,registered_child: %{watcher: pin}) end)
    assert_receive {:sub_build_command,ref,:acquired,owner,wrapper_pid},5000
    {:ok,peer} = :gen_tcp.accept(listener,10_000)
    on_exit(fn -> :gen_tcp.close(peer) end)
    :ok = :inet.setopts(peer,packet: :line)
    {:ok,original_pid} = :gen_tcp.recv(peer,0,5000)
    original_pid = original_pid |> String.trim() |> String.to_integer()
    assert_receive {:sub_build_command,^ref,:root_retired,^owner,^wrapper_pid},5000
    assert original_pid != wrapper_pid
    assert Process.alive?(owner) and Task.yield(task,0) == nil
    snapshot = Sub.BuildRegisteredChildCommand.Lane.snapshot()
    assert snapshot.outstanding == 1
    [obligation] = snapshot.obligations
    assert obligation.registered_child.owner_pid == original_pid
    refute obligation.native_retired or obligation.worker_down
    :ok = :gen_tcp.send(peer,<<1>>)
    result = Task.await(task,10_000)
    assert result.state == "exited" and result.native_retirement_verified
    assert result.registered_child.owner_pid == original_pid
    assert result.registered_child.registered_before_admission and result.registered_child.original_wait_observed
    assert result.registered_child.watcher_eof and result.registered_child.watcher_exit == 0
    assert result.registered_child.watcher_down_observed and result.owner_down_observed
    assert Sub.BuildRegisteredChildCommand.Lane.snapshot().outstanding == 0
    # The completed caller has exited. Its enriched registered-child evidence
    # must not leave an old reservation that fences this new caller.
    next = Sub.BuildRegisteredChildCommand.run!(python,["-I","-B","-c","print('next-original-owner')"],
      cd: root,audit: root,timeout: 5000,max_output: 65_536)
    assert next.output == "next-original-owner\n"
    assert next.owner_down_observed and next.native_retirement_verified
    File.rm_rf!(root)
  end

  test "native scope joins the actual clock PID and original target wait before lane release" do
    root = Path.join(System.tmp_dir!(), "sub-native-scope-command-" <> Integer.to_string(System.unique_integer([:positive, :monotonic])))
    File.mkdir!(root)
    python = System.fetch_env!("SUB_QUALIFICATION_PYTHON")
    result = Sub.BuildNativeScopeCommand.scope!(python,
      ["-I", "-S", "-B", "-c", "import os;print(os.getpid())"],
      python: python, cd: root, audit: root, timeout: 15_000, max_output: 65_536)
    assert result.state == "exited" and result.native_retirement_verified
    receipt = result.scope
    assert receipt["clock_observation"]["os_pid"] == receipt["clock_command"]["os_pid"]
    assert receipt["clock_command"]["command_id"] != receipt["helper_command"]["command_id"]
    clock = "#{receipt["clock_observation"]["os_pid"]} #{receipt["clock_observation"]["monotonic_ns"]}\n"
    assert File.read!(receipt["clock_command"]["output_path"]) == clock
    assert receipt["clock_command"]["output_bytes"] == byte_size(clock)
    assert receipt["clock_command"]["output_sha256"] == Base.encode16(:crypto.hash(:sha256, clock), case: :lower)
    [command] = receipt["ownership"]["commands"]
    assert command["target"]["wait_observed"] and command["target"]["exit_code"] == 0
    assert String.trim(result.output) == Integer.to_string(command["target"]["os_pid"])
    assert command["target"]["os_pid"] != command["os_pid"]
    assert command["target"]["os_pid"] != receipt["ownership"]["owner_pid"]
    assert Sub.BuildNativeScopeCommand.Lane.snapshot() == %{capacity: 32, outstanding: 0, fenced: false, obligations: []}
    File.rm_rf!(root)
  end
end
