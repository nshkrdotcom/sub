defmodule SubInd.Local.InteractionTest do
  use ExUnit.Case, async: true
  alias SubInd.Local.TestFixture
  @moduletag SubInd.Local.TestFixture.placement_tags(:requires_independent_placement)

  setup do
    TestFixture.require_live_placement!()
    :ok
  end

  test "closed input with discarded output observes natural EOF without managed drain" do
    {handle, _} = start([stdin: :closed, stdout: :discard, stderr: :discard], ["run-eof"], 0)

    try do
      assert {:ok,
              %{
                termination_reason: :natural,
                cleanup: {:confirmed, _},
                output_complete?: true,
                stream_summaries: summaries,
                root_exit: root
              }} =
               SubInd.wait(handle, timeout: 10_000)

      assert summaries == %{}
      assert root in [{:code, 0}, {:windows_code, 0}]

      assert {:ok, %{stdin_closed?: true, retained_bytes: 0, streams: streams}} =
               SubInd.status(handle)

      assert streams == %{}
    after
      retire(handle)
    end
  end

  test "input-only custody preserves the explicit close barrier" do
    {handle, _} = start([stdin: :pipe, stdout: :discard, stderr: :discard], ["run-eof"], 0)

    try do
      assert {:ok, %{stdin_closed?: false, streams: streams}} = SubInd.status(handle)
      assert streams == %{}
      assert {:ok, %{"stdin_close_requested" => true}} = SubInd.close_stdin(handle)

      assert {:ok, %{termination_reason: :natural, cleanup: {:confirmed, _}}} =
               SubInd.wait(handle, timeout: 10_000)

      assert {:ok, %{stdin_close_requested?: true, stdin_closed?: true}} = SubInd.status(handle)
    after
      retire(handle)
    end
  end

  test "capture-only and merged output retain channel identity with closed input" do
    for {layout, channel} <- [
          {[stdin: :closed, stdout: :discard, stderr: :capture], :stderr},
          {[stdin: :closed, stdout: :capture, stderr: :merge], :stdout}
        ] do
      {handle, _} = start(layout, ["run-copy-ok"], 524_288)

      try do
        bytes =
          SubInd.stream(handle, channel, ack: :on_next, timeout: 10_000)
          |> Enum.map(fn
            %{data: data, gap: nil, truncation: nil} -> data
            unexpected -> flunk("unexpected stream result: #{inspect(unexpected)}")
          end)
          |> IO.iodata_to_binary()

        assert bytes == :binary.copy(<<0xAB>>, 300_000)

        assert {:ok,
                %{termination_reason: :natural, output_complete?: true, cleanup: {:confirmed, _}}} =
                 SubInd.wait(handle, timeout: 10_000)
      after
        retire(handle)
      end
    end
  end

  defp start(layout, args, bytes) do
    %{id: namespace} = TestFixture.bind!(TestFixture.private_dir!())
    client = TestFixture.client()

    opts =
      layout ++
        [
          session_id: :crypto.strong_rand_bytes(16),
          operation_id: :crypto.strong_rand_bytes(16),
          deadline_ms: 30_000,
          drain_timeout_ms: 1000,
          cancel_plan: [kill: 0],
          output: %{bytes: bytes, overflow: :block, retention_ms: 5000}
        ]

    assert {:ok, anchor, raw} = SubInd.plan(client, namespace, TestFixture.path(), args, opts)
    assert {:ok, ^anchor} = SubInd.prepare(client, anchor, raw)
    assert {:ok, handle} = TestFixture.connect(anchor)
    assert {:ok, _} = SubInd.start(handle, raw)
    {handle, anchor}
  end

  defp retire(handle) do
    assert {:ok, _} = SubInd.kill(handle)
    assert {:ok, %{cleanup: {:confirmed, _}}} = SubInd.wait(handle, timeout: 10_000)
    assert :ok = SubInd.forget(handle)
  end
end
