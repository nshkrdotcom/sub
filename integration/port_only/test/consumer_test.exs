defmodule SubPortConsumerTest do
  use ExUnit.Case, async: true

  test "base dependency installs a native port without a companion" do
    assert :ok = SubPortConsumer.smoke!()
  end
end
