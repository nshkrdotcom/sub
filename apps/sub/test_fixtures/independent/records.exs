defmodule SubInd.Local.TestRecords do
  @moduledoc false
  alias SubInd.Contract.{Handle, RecoveryAnchor}
  alias SubInd.Local.Independent
  @windows match?({:win32, _}, :os.type())

  def rotate!(path) do
    ns = Base.decode16!(Path.basename(path), case: :lower)
    {:ok, digest, old} = Independent.generation(path, ns)
    context = {path, ns, digest, old}
    records(Enum.map(1..255, fn _ -> anchor(context) end), "never_started")
    {:ok, ^digest, current} = Independent.generation(path, ns)
    <<prior::128>> = old
    true = current == <<prior + 1::128>>
    :ok
  end

  def anchor({_path, ns, digest, incarnation}) do
    %RecoveryAnchor{
      handle: %Handle{namespace: ns, id: fresh(), incarnation: incarnation},
      operation_id: fresh(),
      digest: String.duplicate("a", 64),
      profile_sha256: String.duplicate("a", 64),
      artifact: digest,
      bytes: 65_536,
      claim_ms: 1000
    }
  end

  def records(anchors, phase) do
    if @windows do
      ids = Enum.map(anchors, &hex(&1.handle.id))

      {_, 0} =
        System.cmd(SubInd.Local.TestFixture.path(), [
          "owned-records",
          SubInd.Local.TestFixture.dir(hd(anchors)),
          phase | ids
        ])
    end

    rows = Enum.map(anchors, &record(&1, phase))
    path = Path.join(SubInd.Local.TestFixture.dir(hd(anchors)), "generation")
    catalog = path |> File.read!() |> JSON.decode!()
    File.write!(path, JSON.encode!(Map.update!(catalog, "records", &(&1 ++ rows))))
  end

  defp record(anchor, phase) do
    dir = directory(anchor)

    unless @windows do
      File.mkdir!(dir)
      File.chmod!(dir, 0o700)
      private_file(Path.join(dir, "life"), "")
    end

    key = :crypto.strong_rand_bytes(32)
    if phase == "reserved", do: private_file(Path.join(dir, "credential"), key)

    %{
      "schema" => 1,
      "profile" => "local_vm_independent",
      "containment" => if(@windows, do: "strong", else: "root"),
      "anchor" => RecoveryAnchor.wire(anchor),
      "phase" => phase,
      "owner" => nil,
      "launch_commitment" => String.duplicate("b", 64),
      "credential_digest" => hex(:crypto.hash(:sha256, key)),
      "endpoint" => nil
    }
  end

  defp private_file(path, data) do
    File.write!(path, data, if(@windows, do: [:binary], else: [:binary, :exclusive]))
    unless @windows, do: File.chmod!(path, 0o600)
  end

  def directory(anchor),
    do: Path.join(SubInd.Local.TestFixture.dir(anchor), hex(anchor.handle.id))

  def fresh, do: :crypto.strong_rand_bytes(16)
  defp hex(bytes), do: Base.encode16(bytes, case: :lower)
end
