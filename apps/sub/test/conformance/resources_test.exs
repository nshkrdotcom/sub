defmodule Sub.ResourcesTest do
  use ExUnit.Case, async: true
  alias Sub.Contract.{Capabilities, Error}
  alias Sub.Test.Fixture, as: F

  @moduletag :conformance

  test "required capabilities are checked against the session before the executable runs" do
    assert {:error, %Error{code: :unsupported_capability, retry: :never}} =
             Sub.spawn(F.path(), ["hold"],
               io: {:terminal, %{rows: 24, columns: 80, echo: true}},
               required_capabilities: [:independent_stderr]
             )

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
      assert {:error, %Error{code: :unsupported_capability}} =
               Sub.spawn(F.path(), ["process-limit"], limits: %{pids: 1})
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
