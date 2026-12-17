defmodule Sub.ResourcesTest do
  use ExUnit.Case, async: true
  alias Sub.Contract.{Capabilities, Error}
  alias Sub.Test.Fixture, as: F

  @moduletag :conformance

  test "required capabilities are checked against the session before the executable runs" do
    assert {:error, %Error{code: :unsupported_capability, retry: :never, session_id: id}} =
             Sub.spawn(F.path(), ["hold"],
               io: {:terminal, %{rows: 24, columns: 80, echo: true}},
               required_capabilities: [:independent_stderr]
             )

    assert {:ok, failed} = Sub.lookup(id)
    on_exit(fn -> F.cleanup(failed) end)
    assert {:ok, %{termination_reason: :spawn_error}} = Sub.wait(failed, timeout: 10_000)

    actual = if match?({:win32, _}, :os.type()), do: :strong, else: :group
    h = F.session(["hold"], required_capabilities: [containment_actual: actual])

    assert {:ok, %{capabilities: %Capabilities{containment_actual: ^actual, terminal: :none}}} =
             Sub.status(h)

    assert {:ok, %{fields: fields}} = Sub.stats(h)
    assert is_integer(fields["pid"])

    if match?({:win32, _}, :os.type()) do
      assert is_integer(fields["root_cpu_100ns"])
      assert is_integer(fields["job_processes"])
    else
      assert is_integer(fields["root_cpu_ticks"])
      assert fields["root_cpu_tick_hz"] > 0
    end
  end

  test "native text queries preserve complete responses and nonzero exit status" do
    assert {:ok, path} = Sub.Transport.artifact()
    assert {:ok, raw} = Sub.NativeCommand.run(path, ["version"], 5000)
    assert String.trim(raw) == "subd 0.1.0 protocol 1.0"

    assert {:error, %{reason: :probe_exit, exit_status: 1}} =
             Sub.NativeCommand.run(path, ["vm-identity", "not-a-pid"], 5000)

    assert {:error, %{reason: :probe_oversize}} =
             Sub.NativeCommand.run(path, ["version"], 5000, max_bytes: 1)
  end

  test "native resource census samples the BEAM and an exact running fixture" do
    h = F.session(["hold"])
    F.read_until(h, :stdout, "READY")
    assert {:ok, pid} = Sub.os_pid(h)
    assert {:ok, helper} = Sub.Transport.artifact()

    assert {:ok, raw} = F.command(["process-census", System.pid(), helper, F.path()])

    assert %{"beam" => beam, "fixtures" => fixtures, "helpers" => [_ | _]} = JSON.decode!(raw)
    assert beam["pid"] == String.to_integer(System.pid())
    assert is_integer(beam["rss_bytes"]) and beam["rss_bytes"] > 0
    assert is_integer(beam["threads"]) and beam["threads"] > 0
    workload = Enum.find(fixtures, &(&1["pid"] == pid))
    assert %{"pid" => ^pid} = workload
    assert is_integer(workload["rss_bytes"]) and workload["rss_bytes"] > 0
    assert is_integer(workload["threads"]) and workload["threads"] > 0
    field = if match?({:win32, _}, :os.type()), do: "handles", else: "file_descriptors"
    assert is_integer(beam[field]) and beam[field] > 0
    assert is_integer(workload[field]) and workload[field] > 0
  end

  test "requested memory limit rejects an actual allocation above the limit" do
    assert {:ok, result, %{stdout: output}} =
             Sub.run(F.path(), ["memory-limit"], limits: %{memory_bytes: 128 * 1024 * 1024})

    assert String.trim(output) == "allocation_denied"
    assert result.root_exit in [{:code, 0}, {:windows_code, 0}]
  end

  test "native CPU limit terminates a busy workload independently of the client" do
    h = F.session(["cpu-limit"], limits: %{cpu_seconds: 1})
    F.read_until(h, :stdout, "READY")
    assert {:ok, result} = Sub.wait(h, timeout: 20_000)
    refute result.root_exit in [{:code, 0}, {:windows_code, 0}]
    assert {:confirmed, _} = result.cleanup
  end

  test "process count limit is enforced by a Windows job or requires delegation on Linux" do
    if match?({:win32, _}, :os.type()) do
      assert {:ok, result, %{stdout: output}} =
               Sub.run(F.path(), ["process-limit"], limits: %{pids: 1})

      assert String.trim(output) == "process_denied"
      assert result.root_exit == {:windows_code, 0}
    else
      assert {:error, %Error{code: :unsupported_capability, session_id: id}} =
               Sub.spawn(F.path(), ["process-limit"], limits: %{pids: 1})

      assert {:ok, failed} = Sub.lookup(id)
      on_exit(fn -> F.cleanup(failed) end)
      assert {:ok, %{termination_reason: :spawn_error}} = Sub.wait(failed, timeout: 10_000)
    end
  end

  test "missing executable reports no process creation and retains the native failure identity" do
    missing = Path.join(F.recovery_dir(), "missing.exe")

    assert {:error, %Error{code: :spawn_failed, stage: :spawn, session_id: id, detail: detail}} =
             Sub.spawn(missing, [])

    assert detail["cleanup"] == ["not_requested"]
    assert detail["containment_actual"] == nil
    assert {:ok, h} = Sub.lookup(id)
    on_exit(fn -> F.cleanup(h) end)
    assert {:ok, result} = Sub.wait(h, timeout: 10_000)
    assert result.termination_reason == :spawn_error
    assert result.cleanup == :not_requested
  end

  test "Windows token requests require an exact configured identity and headless environment" do
    identity = %{pid: 43, creation_time: "133000000000000000", sid: "S-1-5-21-123-456-789-1001"}
    request = {:windows, identity}

    context = %{
      owner: self(),
      id: <<0::128>>,
      cwd: "C:/test",
      env: %{"LEAK" => "parent"},
      windows: true,
      state_dir: nil,
      transport: :port,
      windows_credentials: []
    }

    opts = [credentials: request, env_mode: :replace, env: %{"SystemRoot" => "C:/Windows"}]

    assert {:error, %Error{code: :unsupported_capability}} =
             Sub.Core.validate("fixture.exe", [], opts, context)

    authorized = %{context | windows_credentials: [request]}
    assert {:ok, spec} = Sub.Core.validate("fixture.exe", [], opts, authorized)
    assert spec.native.credentials == identity
    assert spec.native.env == %{"SystemRoot" => "C:/Windows"}

    for invalid <- [
          Keyword.put(opts, :credentials, {:windows, %{identity | creation_time: "1"}}),
          Keyword.delete(opts, :env_mode),
          Keyword.put(opts, :io, {:terminal, %{rows: 25, columns: 80, echo: true}})
        ] do
      assert {:error, %Error{code: :unsupported_capability}} =
               Sub.Core.validate("fixture.exe", [], invalid, authorized)
    end

    assert {:error, %Error{code: :unsupported_capability}} =
             Sub.Core.validate("fixture.exe", [], opts, %{authorized | windows: false})
  end

  test "Unix credential requests require an exact configured identity" do
    request = {:unix, %{uid: 65_534, gid: 65_534}, []}

    context = %{
      owner: self(),
      id: <<0::128>>,
      cwd: "/tmp",
      env: %{},
      windows: false,
      state_dir: nil,
      transport: :port,
      unix_credentials: []
    }

    assert {:error, %Error{code: :unsupported_capability}} =
             Sub.Core.validate("fixture", [], [credentials: request], context)

    assert {:ok, spec} =
             Sub.Core.validate("fixture", [], [credentials: request], %{
               context
               | unix_credentials: [request]
             })

    assert spec.native.credentials == %{uid: 65_534, gid: 65_534, groups: []}

    assert {:error, %Error{code: :unsupported_capability}} =
             Sub.Core.validate("fixture", [], [credentials: request], %{
               context
               | windows: true,
                 unix_credentials: [request]
             })
  end
end
