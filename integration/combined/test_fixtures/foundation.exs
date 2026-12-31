defmodule Sub.Foundation.RemoteFixture do
  @moduledoc false
  import ExUnit.Assertions
  @route_keys ~w(address port data_address data_port server_name certfile keyfile cacertfile profiles)
  @route_atoms [:address, :port, :data_address, :data_port, :server_name, :certfile, :keyfile, :cacertfile, :profiles]

  def host! do
    path = System.fetch_env!("SUB_FOUNDATION_HOST")
    %{"schema" => "sub.foundation.host/1", "remote" => remote} = JSON.decode!(File.read!(path))
    assert Enum.sort(Map.keys(remote)) == ~w(agent_host_id controller_host_id namespace profile route)
    assert is_binary(remote["agent_host_id"]) and remote["agent_host_id"] != remote["controller_host_id"]
    assert Enum.sort(Map.keys(remote["route"])) == Enum.sort(@route_keys)
    route = Map.new(Enum.zip(@route_keys, @route_atoms), fn {text, atom} -> {atom, remote["route"][text]} end)
    # Distinct labels alone are not a two-host route. Reject loopback and every
    # assigned controller address; normal pinned mTLS verifies the server identity.
    {:ok, interfaces} = :inet.getifaddrs()
    local = for {_name, properties} <- interfaces, {:addr, address} <- properties, do: address
    for text <- [route.address, route.data_address] do
      assert {:ok, address} = :inet.parse_address(String.to_charlist(text))
      refute address in local
      refute match?({127, _, _, _}, address)
      refute match?({0, 0, 0, 0, 0, 0xFFFF, high, _} when high in 0x7F00..0x7FFF, address)
      refute address in [{0, 0, 0, 0}, {0, 0, 0, 0, 0, 0, 0, 0}, {0, 0, 0, 0, 0, 0, 0, 1}]
    end
    assert {:ok, <<_::128>> = namespace} = Base.decode16(remote["namespace"], case: :lower)
    assert namespace != <<0::128>>
    assert Map.has_key?(route.profiles, remote["profile"])
    assert {:ok, client} = SubRemote.client(route: {:agent, remote["agent_host_id"]}, routes: %{remote["agent_host_id"] => route})
    %{client: client, namespace: namespace, profile: remote["profile"], host: remote["agent_host_id"]}
  end

  def spawn!(fixture, mode, options \\ []) do
    opts = Keyword.merge([deadline_ms: 30_000, drain_timeout_ms: 1000, cancel_plan: [kill: 0],
      stdin: :pipe, stdout: :capture, stderr: :discard,
      output: %{bytes: 1_048_576, overflow: :block, retention_ms: 5000}], options)
    assert {:ok, handle} = SubRemote.spawn(fixture.client, fixture.namespace, fixture.profile, [mode], opts)
    assert handle.mode == :remote_direct and handle.host == fixture.host
    handle
  end

  def write!(handle, bytes) do
    operation = :crypto.strong_rand_bytes(16)
    assert {:ok, %{op_id: ^operation, accepted_bytes: count}} = SubRemote.write(handle, bytes, op_id: operation)
    assert count == byte_size(bytes)
    assert {:ok, %{state: :written, written_bytes: ^count}} = SubRemote.await_write(handle, operation, 5000)
    operation
  end

  def read!(handle, expected, cursor \\ 0) do
    finish = System.monotonic_time(:millisecond) + 10_000
    read_until!(handle, expected, cursor, <<>>, finish)
  end

  defp read_until!(handle, expected, cursor, collected, finish) do
    left = finish - System.monotonic_time(:millisecond)
    assert left > 0, "original fixture read end expired"
    assert {:ok, item} = SubRemote.read(handle, :stdout, cursor, timeout: left)
    assert item.gap == nil and item.truncation == nil
    actual = collected <> item.data
    assert byte_size(actual) <= byte_size(expected), "unexpected fixture bytes"
    assert binary_part(expected, 0, byte_size(actual)) == actual
    assert :ok = SubRemote.ack(handle, :stdout, item.next_cursor)
    if actual == expected do
      item.next_cursor
    else
      refute item.eof?
      assert byte_size(item.data) > 0, "a successful nonterminal read must make physical progress"
      read_until!(handle, expected, item.next_cursor, actual, finish)
    end
  end

  def finish!(handle) do
    assert {:ok, result} = SubRemote.wait(handle, timeout: 10_000)
    assert {:confirmed, _scope} = result.cleanup
    assert :ok = SubRemote.forget(handle)
    result
  end

  def retire(handle) do
    SubRemote.kill(handle)
    SubRemote.wait(handle, timeout: 10_000)
    SubRemote.forget(handle)
  end

  def history!(name, facts, barriers) do
    path = Path.join(System.fetch_env!("SUB_FOUNDATION_HISTORY"), name <> ".json")
    record = %{"schema" => "sub.foundation.remote-history/1", "name" => name,
      "facts" => facts, "barriers" => barriers, "cleanup" => "complete"}
    File.open!(path, [:write, :binary, :exclusive], fn io ->
      :ok = IO.binwrite(io, JSON.encode!(record)); :ok = :file.sync(io)
    end)
  end
end
