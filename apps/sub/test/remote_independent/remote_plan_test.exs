defmodule SubInd.RemotePlanTest do
  use ExUnit.Case, async: true
  alias SubIndRemote.Plan
  alias SubInd.Contract.{Handle, RecoveryAnchor}
  alias SubCore.Contract.Error

  test "remote discard uses the same zero reservation for the request and returned intent" do
    opts = Keyword.update!(options(), :output, &%{&1 | bytes: 524_288})
    {anchor, raw} = anchored(spec(:pipe))
    assert %{output: %{bytes: 0}} = Plan.remote_options(opts)
    assert Plan.remote_matches?(anchor, raw, opts, ["serve"])

    assert %{output: %{bytes: 524_288}} =
             Plan.remote_options(Keyword.put(opts, :stdout, :capture))
  end

  test "default and explicit pipe keep the legacy exact option keys; closed is explicit" do
    options = options()
    refute Map.has_key?(Plan.remote_options(options), :stdin)

    assert Plan.remote_options(options) ==
             Plan.remote_options(Keyword.put(options, :stdin, :pipe))

    assert Map.put(Plan.remote_options(options), :stdin, :closed) ==
             Plan.remote_options(Keyword.put(options, :stdin, :closed))
  end

  test "a valid digest cannot hide dropped closed input or a changed requested layout" do
    for stdin <- [:pipe, :closed] do
      opts = Keyword.put(options(), :stdin, stdin)
      spec = spec(stdin)
      {anchor, raw} = anchored(spec)
      assert Plan.remote_matches?(anchor, raw, opts, ["serve"])

      for changed <- [
            Map.put(spec, "stdin", if(stdin == :pipe, do: "closed", else: "pipe")),
            Map.put(spec, "stdout", "capture"),
            Map.put(spec, "stderr", "capture"),
            Map.put(spec, "output_bytes", 1),
            Map.put(spec, "lease_ms", 300),
            Map.put(spec, "args", ["other"]),
            Map.put(spec, "unexpected", true)
          ] do
        {changed_anchor, changed_raw} = anchored(changed)
        refute Plan.remote_matches?(changed_anchor, changed_raw, opts, ["serve"])
      end
    end
  end

  test "remote stdin rejects non-domain and duplicate values before synchronous or async work" do
    route = %{
      address: "127.0.0.1",
      port: 19_431,
      data_address: "127.0.0.1",
      data_port: 19_432,
      server_name: "worker",
      certfile: Path.expand("absent/client.pem", __DIR__),
      keyfile: Path.expand("absent/client.key", __DIR__),
      cacertfile: Path.expand("absent/ca.pem", __DIR__),
      profiles: %{"service" => String.duplicate("c", 64)}
    }

    assert {:ok, client} =
             SubIndRemote.client(
               route: {:agent, "worker"},
               routes: %{"worker" => route}
             )

    command = {:plan, <<3::128>>, {:profile, "service"}, ["serve"]}

    for invalid <- [
          [stdin: nil],
          [stdin: "closed"],
          [stdin: :open],
          [stdin: false],
          [stdin: :pipe, stdin: :closed]
        ] do
      opts = invalid ++ options()

      assert {:error, %Error{code: :invalid_spec, stage: :validation}} =
               SubInd.plan(client, <<3::128>>, {:profile, "service"}, ["serve"], opts)

      assert {:error, %Error{code: :invalid_spec, stage: :validation}} =
               SubInd.submit(client, command, opts)
    end
  end

  test "profile environment ordering stays authoritative while duplicate keys remain invalid" do
    opts = Keyword.put(options(), :stdin, :closed)
    spec = Map.put(spec(:closed), "env", [["Z", "last"], ["A", "first"]])
    {anchor, raw} = anchored(spec)
    assert Plan.remote_matches?(anchor, raw, opts, ["serve"])
    assert JSON.decode!(raw)["env"] == [["Z", "last"], ["A", "first"]]

    duplicate = Map.put(spec, "env", [["A", "first"], ["A", "second"]])
    {anchor, raw} = anchored(duplicate)
    refute Plan.remote_matches?(anchor, raw, opts, ["serve"])

    windows =
      spec
      |> Map.put("containment", "strong")
      |> Map.put("executable", "C:\\approved\\service.exe")
      |> Map.put("cwd", "C:\\approved")
      |> Map.put("env", [["Path", "one"], ["PATH", "two"]])

    {anchor, raw} = anchored(windows)
    refute Plan.remote_matches?(anchor, raw, Keyword.put(opts, :containment, :strong), ["serve"])
  end

  defp options do
    [
      session_id: <<1::128>>,
      operation_id: <<2::128>>,
      deadline_ms: 30_000,
      drain_timeout_ms: 1000,
      containment: :root,
      stdout: :discard,
      stderr: :discard,
      output: %{bytes: 0, overflow: :block, retention_ms: 1000}
    ]
  end

  defp spec(stdin) do
    %{
      "executable" => "/approved/service",
      "args" => ["serve"],
      "cwd" => "/approved",
      "env" => [],
      "containment" => "root",
      "stdin" => Atom.to_string(stdin),
      "stdout" => "discard",
      "stderr" => "discard",
      "bootstrap" => nil,
      "deadline_ms" => 30_000,
      "idle_timeout_ms" => nil,
      "drain_timeout_ms" => 1000,
      "required_capabilities" => [],
      "overflow" => "block",
      "output_bytes" => 0,
      "retention_ms" => 1000,
      "cancel_plan" => [["kill", 0]],
      "detach_policy" => "retain",
      "lease_ms" => nil
    }
  end

  defp anchored(spec) do
    raw = JSON.encode!(spec)
    digest = :crypto.hash(:sha256, raw) |> Base.encode16(case: :lower)

    anchor = %RecoveryAnchor{
      handle: %Handle{
        host: "worker",
        namespace: <<3::128>>,
        id: <<1::128>>,
        incarnation: <<4::128>>
      },
      operation_id: <<2::128>>,
      digest: digest,
      artifact: String.duplicate("b", 64),
      profile_id: "service",
      profile_sha256: String.duplicate("c", 64),
      bytes: 0,
      claim_ms: 10_000
    }

    {anchor, raw}
  end
end
