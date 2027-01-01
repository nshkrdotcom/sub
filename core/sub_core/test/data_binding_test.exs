defmodule SubCore.DataBindingTest do
  use ExUnit.Case, async: true
  alias SubCore.Wire.DataBinding

  @handle %{
    host: "original-host",
    mode: :local_direct,
    namespace: <<1::128>>,
    id: <<2::128>>,
    incarnation: <<3::128>>
  }
  defp offer do
    %{
      "host_id" => @handle.host,
      "namespace_id" => Base.encode16(@handle.namespace, case: :lower),
      "session_id" => Base.encode16(@handle.id, case: :lower),
      "incarnation" => Base.encode16(@handle.incarnation, case: :lower),
      "control_attachment_epoch" => 7,
      "data_generation" => 9,
      "data_binding_id" => String.duplicate("a", 64),
      "role" => "data",
      "protocol" => [3, 0],
      "endpoint" => "/private/native/data",
      "remaining_ms" => 1000
    }
  end

  test "offer fixes exact identity, original absolute end and one data-role subject" do
    assert {:ok, binding} = DataBinding.offer(@handle, 7, offer(), 100, 150)
    assert binding.deadline == 150
    assert binding.subject.role == :data
    assert binding.subject.generation == 9
    assert DataBinding.ready?(binding, Map.put(DataBinding.hello(binding), "ready", true))
    refute DataBinding.ready?(binding, Map.put(DataBinding.hello(binding), "ready", false))

    assert DataBinding.unbind(binding) == %{
             data_generation: 9,
             data_binding_id: String.duplicate("a", 64)
           }

    for {key, bad} <- [
          {"host_id", "another-host"},
          {"data_generation", 0},
          {"control_attachment_epoch", 8},
          {"data_binding_id", String.duplicate("A", 64)},
          {"remaining_ms", 10_001},
          {"protocol", [2, 0]}
        ] do
      assert {:error, :invalid_data_offer} =
               DataBinding.offer(@handle, 7, Map.put(offer(), key, bad), 100, 150)
    end

    assert {:error, _} = DataBinding.offer(@handle, 7, offer(), 150, 150)
  end

  test "only remote offers carry their configured agent pair, never native DATA_HELLO" do
    value = Map.put(offer(), "pair_id", String.duplicate("b", 64))
    assert {:error, _} = DataBinding.offer(@handle, 7, value, 100, 150)
    remote = %{@handle | mode: :remote_direct}
    assert {:ok, binding} = DataBinding.offer(remote, 7, value, 100, 150)
    refute Map.has_key?(DataBinding.hello(binding), "pair_id")
    assert {:error, _} = DataBinding.offer(remote, 7, offer(), 100, 150)
  end
end
