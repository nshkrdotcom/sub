defmodule Sub.StartAdmissionTest do
  use ExUnit.Case, async: false
  alias Sub.Contract.{Error, Result}
  @supervisor Sub.Runtime.SessionSupervisor
  @table :sub_pending_starts

  @tag :tmp_dir
  test "startup saturation and caller death do not queue configs or launch stale tickets", %{
    tmp_dir: dir
  } do
    suffix = if match?({:win32, _}, :os.type()), do: ".exe", else: ""

    fixture =
      Path.join([to_string(:code.priv_dir(:sub)), "test-fixtures", "startup_fixture" <> suffix])

    marker = Path.join(dir, "must-not-launch")
    parent = self()
    supervisor = Process.whereis(@supervisor)
    assert :ets.info(@table, :size) == 0
    :ok = :sys.suspend(supervisor)
    slice = binary_part(:binary.copy("q", 2_000_000), 0, 512)

    opts = [
      timeout: 30_000,
      env: %{"SUB_STARTUP_TOKEN" => "admission", "SUB_TEST_SLICE" => slice}
    ]

    callers =
      for _ <- 1..32 do
        spawn(fn ->
          result = Sub.spawn(fixture, ["hold", marker], opts)
          send(parent, {:unexpected_launch, result})
        end)
      end

    try do
      await(fn -> ready_starts() == 32 end)
      await(fn -> elem(Process.info(supervisor, :message_queue_len), 1) >= 32 end)

      # The supervisor mailbox contains identity tickets rather than configs.
      {:messages, messages} = Process.info(supervisor, :messages)
      assert Enum.all?(messages, &(:erlang.external_size(&1) < 1024))

      for {_, _, _, config} <- :ets.tab2list(@table) do
        [_, value] = Enum.find(config.spec.native.env, fn [key, _] -> key == "SUB_TEST_SLICE" end)
        assert value == slice
        assert :binary.referenced_byte_size(value) == 512
      end

      assert {:error, %Error{code: :busy, stage: :spawn, retry: :safe}} =
               Sub.spawn(fixture, ["hold", marker])

      # Every admitted caller is still blocked in start_child. Kill them and
      # keep the supervisor suspended so all obsolete tickets remain queued.
      assert Enum.sort(callers) ==
               Enum.sort(for [pid] <- :ets.match(@table, {:_, :_, :"$1", :_}), do: pid)

      Enum.each(callers, &Process.exit(&1, :kill))
      await(fn -> Enum.all?(callers, &(not Process.alive?(&1))) end)

      replacement =
        spawn(fn ->
          result =
            Sub.spawn(fixture, ["exit", Path.join(dir, "replacement")],
              owner: parent,
              timeout: 20_000,
              env: %{"SUB_STARTUP_TOKEN" => "replacement"}
            )

          send(parent, {:replacement, result})
        end)

      await(fn ->
        :ets.select_count(@table, [{{:_, :_, replacement, :"$1"}, [{:is_map, :"$1"}], [true]}]) ==
          1
      end)

      assert :ets.info(@table, :size) <= 32
      assert ready_starts() == 1
      refute File.exists?(marker)
    after
      Enum.each(callers, &Process.exit(&1, :kill))
      :sys.resume(supervisor)
    end

    assert_receive {:replacement, {:ok, h}}, 20_000
    expected_exit = if match?({:win32, _}, :os.type()), do: {:windows_code, 42}, else: {:code, 42}
    assert {:ok, %Result{root_exit: ^expected_exit}} = Sub.wait(h, timeout: 10_000)
    assert :ok = Sub.forget(h)
    assert File.regular?(Path.join(dir, "replacement"))
    refute File.exists?(marker)
    refute_received {:unexpected_launch, _}
    await(fn -> :ets.info(@table, :size) == 0 end)
  end

  @tag :tmp_dir
  test "expired queued START never acquires a root", %{tmp_dir: dir} do
    suffix = if match?({:win32, _}, :os.type()), do: ".exe", else: ""

    fixture =
      Path.join([to_string(:code.priv_dir(:sub)), "test-fixtures", "startup_fixture" <> suffix])

    marker = Path.join(dir, "expired")
    parent = self()
    supervisor = Process.whereis(@supervisor)
    :ok = :sys.suspend(supervisor)

    caller =
      spawn(fn ->
        result =
          Sub.spawn(fixture, ["hold", marker],
            timeout: 2000,
            env: %{"SUB_STARTUP_TOKEN" => "expired"}
          )

        send(parent, {:expired_start, result})
      end)

    try do
      await(fn -> ready_starts() == 1 end)
      [{_, _, ^caller, %{start_deadline: deadline}}] = :ets.tab2list(@table)
      await(fn -> System.monotonic_time(:millisecond) >= deadline end)
    after
      :sys.resume(supervisor)
    end

    assert_receive {:expired_start, {:error, %Error{code: :timeout, retry: :safe}}}, 5000
    refute File.exists?(marker)
    await(fn -> :ets.info(@table, :size) == 0 end)
  end

  defp ready_starts do
    :ets.select_count(@table, [{{:_, :_, :_, :"$1"}, [{:is_map, :"$1"}], [true]}])
  end

  defp await(fun, deadline \\ nil) do
    deadline = deadline || System.monotonic_time(:millisecond) + 10_000

    unless fun.() do
      assert System.monotonic_time(:millisecond) < deadline
      Process.sleep(10)
      await(fun, deadline)
    end
  end
end
