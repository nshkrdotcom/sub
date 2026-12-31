# Fixed original-process handshake. The Python owner pins and queries this
# actual running BEAM PID before acknowledging it; no child shell guesses it.
defmodule Sub.Foundation.Toolchain do
  def main([directory, nonce, target]) do
    true = Path.type(directory) == :absolute and File.dir?(directory)
    true = Regex.match?(~r/\A[0-9a-f]{32}\z/, nonce)
    true = target in ~w(x86_64-unknown-linux-gnu aarch64-unknown-linux-gnu x86_64-pc-windows-msvc aarch64-pc-windows-msvc)
    original_end = System.monotonic_time(:millisecond) + 30_000
    pid = :os.getpid() |> to_string() |> String.to_integer()
    request = %{"schema" => "sub.foundation.native-request/1", "process_id" => pid,
      "nonce" => nonce, "target" => target}
    publish!(Path.join(directory, "ready.json"), request)
    ack_bytes = await!(Path.join(directory, "ack.json"), original_end)
    ack = JSON.decode!(ack_bytes)
    true = Enum.sort(Map.keys(ack)) == ~w(native nonce observation_sha256 process_id schema target)
    true = ack["schema"] == "sub.foundation.native-ack/1" and ack["native"] == true
    true = ack["nonce"] == nonce and ack["process_id"] == pid and ack["target"] == target
    true = ack["observation_sha256"] == hash(File.read!(Path.join(directory, "observation.json")))
    true = System.monotonic_time(:millisecond) < original_end
    record = %{"schema" => "sub.foundation.toolchain/1", "process_id" => pid, "nonce" => nonce,
      "acknowledgement_sha256" => hash(ack_bytes),
      "otp_release" => to_string(:erlang.system_info(:otp_release)),
      "otp_version" => :code.root_dir() |> Path.join("releases/#{:erlang.system_info(:otp_release)}/OTP_VERSION") |> File.read!() |> String.trim(),
      "elixir" => System.version(), "wordsize" => :erlang.system_info(:wordsize),
      "system_architecture" => to_string(:erlang.system_info(:system_architecture))}
    IO.puts(JSON.encode!(record))
  end

  defp publish!(path, record) do
    false = File.exists?(path)
    staging = path <> ".pending"
    File.open!(staging, [:write, :binary, :exclusive], fn io ->
      :ok = IO.binwrite(io, JSON.encode!(record)); :ok = :file.sync(io)
    end)
    :ok = File.rename(staging, path)
  end

  defp await!(path, original_end) do
    remaining = original_end - System.monotonic_time(:millisecond)
    true = remaining > 0
    case File.read(path) do
      {:ok, bytes} when byte_size(bytes) <= 4096 -> bytes
      {:error, :enoent} ->
        receive do
        after
          min(10, remaining) -> await!(path, original_end)
        end
      _ -> raise "invalid original-process acknowledgement"
    end
  end

  defp hash(bytes), do: :crypto.hash(:sha256, bytes) |> Base.encode16(case: :lower)
end
Sub.Foundation.Toolchain.main(System.argv())
