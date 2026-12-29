defmodule SubInd.Core.Management do
  @moduledoc false
  alias SubCore.Contract.Error

  # Local CLI and SA1 have different envelopes but the same evidence.
  def validate(action, b) do
    ok =
      valid_reply?(action, b)

    if ok, do: {:ok, b}, else: failure(action)
  rescue
    _ -> failure(action)
  end

  defp valid_reply?(k, b) when k in [:list, :admission] do
    map_size(b) == 10 and inventory?(b) and
      if(k == :list, do: census?(b), else: b["count"] == 0)
  end

  defp valid_reply?({:inspect, id}, b) do
    map_size(b) == 9 and valid_id?(b["generation"]) and b["session_id"] == hex(id) and
      inspection?(b)
  end

  defp valid_reply?({:reclaim, sid, gen, op, _}, b) do
    map_size(b) == 9 and b["session_id"] == hex(sid) and b["generation"] == hex(gen) and
      b["operation_id"] == hex(op) and
      b["disposition"] in ["settled", "never_started"] and is_boolean(b["resident_held"]) and
      b["record_held"] == true and decimal?(b["observed_at"], 0)
  end

  defp valid_reply?({:resume, gen}, b) do
    map_size(b) == 4 and b["generation"] == hex(gen) and b["disposition"] == "resumed"
  end

  defp inspection?(%{
         "anchor" => nil,
         "record" => nil,
         "lease_ms" => nil,
         "attachment_epoch" => nil,
         "attach_id" => nil
       }),
       do: true

  defp inspection?(
         %{
           "anchor" => a,
           "record" => row,
           "lease_ms" => lease,
           "attachment_epoch" => epoch,
           "attach_id" => claim
         } = b
       ) do
    valid_row?(row) and row["session"] == b["session_id"] and
      anchor_identity?(a, row, b) and anchor_policy?(a) and
      (is_nil(lease) or lease in 300..300_000) and
      valid_attachment?(row, epoch, claim)
  end

  defp inspection?(_), do: false

  defp valid_attachment?(row, epoch, claim) do
    if row["locked"] do
      attachment?(epoch, claim)
    else
      row["phase"] in ["settled", "never_started"] and is_nil(epoch) and is_nil(claim)
    end
  end

  defp attachment?(nil, nil), do: true

  defp attachment?(epoch, claim),
    do: decimal?(epoch, 1) and valid_id?(claim) and claim != String.duplicate("0", 32)

  defp anchor_identity?(a, row, b) do
    map_size(a) == 12 and a["v"] == 2 and valid_id?(a["operation_id"]) and
      a["operation_id"] != String.duplicate("0", 32) and
      Enum.all?(~w(host_id namespace_id session_id), &(a[&1] == b[&1])) and
      a["generation"] == row["incarnation"] and a["retained_bytes"] == row["bytes"]
  end

  defp anchor_policy?(a) do
    a["claim_ms"] in 100..30_000 and byte_size(a["profile_id"]) in 1..256 and
      (a["profile_id"] != "local-explicit" or a["profile_sha256"] == a["intent_sha256"]) and
      Enum.all?(
        ~w(intent_sha256 artifact_sha256 profile_sha256),
        &Regex.match?(~r/\A[0-9a-f]{64}\z/, a[&1])
      )
  end

  defp decimal?(v, min) do
    is_binary(v) and byte_size(v) in 1..20 and
      String.to_integer(v) in min..18_446_744_073_709_551_615 and
      Integer.to_string(String.to_integer(v)) == v
  end

  @phases ~w(reserved prepared sealed never_started settled)
  def inventory?(b) do
    c = b["capacity"]
    rows = b["rows"]

    valid_id?(b["generation"]) and Enum.all?(~w(pending retiring maintenance), &is_boolean(b[&1])) and
      b["count"] in 0..256 and length(rows) == b["count"] and Enum.all?(rows, &valid_row?/1) and
      Enum.uniq_by(rows, & &1["session"]) == rows and
      capacity?(c, b["deleting"])
  end

  defp capacity?(c, deleting) do
    map_size(c) == 12 and
      Enum.all?(
        @phases ++ ~w(records locked unlocked_debt reclaimable_prepared tombstones),
        &(c[&1] in 0..256)
      ) and
      c["resident"] in 0..32 and c["bytes"] in 0..2_147_483_648 and deleting in 0..256 and
      c["locked"] + c["unlocked_debt"] == c["resident"] and
      c["reclaimable_prepared"] <= c["unlocked_debt"] and
      c["resident"] + c["tombstones"] + deleting == c["records"] and
      Enum.sum(Enum.map(@phases, &c[&1])) + deleting == c["records"]
  end

  defp census?(b) do
    rows = b["rows"]
    c = b["capacity"]

    charged =
      Enum.filter(rows, &(&1["locked"] or &1["phase"] not in ["never_started", "settled"]))

    b["count"] + b["deleting"] == c["records"] and c["locked"] == Enum.count(rows, & &1["locked"]) and
      length(charged) == c["resident"] and
      Enum.sum(Enum.map(charged, & &1["bytes"])) == c["bytes"] and
      c["reclaimable_prepared"] ==
        Enum.count(rows, &(&1["phase"] == "prepared" and not &1["locked"])) and
      Enum.all?(@phases, fn p -> c[p] == Enum.count(rows, &(&1["phase"] == p)) end)
  end

  def valid_row?(
        %{
          "session" => id,
          "incarnation" => inc,
          "scope" => scope,
          "phase" => phase,
          "locked" => locked,
          "bytes" => bytes
        } = row
      ),
      do:
        map_size(row) == 6 and valid_id?(id) and id != String.duplicate("0", 32) and
          valid_id?(inc) and
          scope in ~w(root group strong) and
          phase in ~w(reserved prepared sealed never_started settled) and is_boolean(locked) and
          bytes in 0..67_108_864

  def valid_row?(_), do: false
  defp valid_id?(id), do: is_binary(id) and Regex.match?(~r/\A[0-9a-f]{32}\z/, id)
  defp hex(id), do: Base.encode16(id, case: :lower)

  defp failure({:reclaim, _, _, _, _}),
    do: {:error, Error.new(:outcome_unknown, :recover, :reconcile)}

  defp failure(_), do: {:error, Error.new(:namespace_unverifiable, :recover, :reconcile)}
end
