defmodule SubRemote.Agent do
  @moduledoc false
  import SubAgent.Exchange
  alias SubAgent.TLS

  def run(client, ns, profile, args) do
    at = now() + 10_000

    fields = %{
      profile_id: profile,
      profile_sha256: Map.fetch!(client.route.profiles, profile),
      args: args
    }

    exchange(client, :direct, ns, fields, nil, at, at, fn socket, body, _, id ->
      if body["session_id"] == id, do: collect(socket, id), else: unknown()
    end)
  end

  # The guardian generates a fresh nonce. Only this calling process renews,
  # so a dead caller cannot leave a background renewer behind.
  defp collect(socket, session) do
    case TLS.receive_bytes(socket, 10_000) do
      {:ok, <<_::256>> = challenge} ->
        case TLS.send_bytes(socket, challenge) do
          :ok -> collect(socket, session)
          _ -> unknown()
        end

      {:ok, bytes} ->
        with {:ok,
              %{
                "stdout" => out,
                "stderr" => err,
                "cleanup" => [_, _ | _],
                "root_exit" => [_, _ | _],
                "id" => ^session,
                "output_complete" => complete
              } = result} <- agent(bytes),
             true <- is_boolean(complete),
             {:ok, stdout} <- Base.decode64(out),
             {:ok, stderr} <- Base.decode64(err),
             true <- byte_size(stdout) + byte_size(stderr) <= 65_536 do
          {:ok,
           %{result: SubCore.Contract.Result.from_wire(result), stdout: stdout, stderr: stderr}}
        else
          _ -> unknown()
        end

      _ ->
        unknown()
    end
  end
end
