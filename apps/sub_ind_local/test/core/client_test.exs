defmodule SubIndLocal.ClientTest do
  use ExUnit.Case, async: true
  alias SubCore.Contract.Error

  test "local construction is explicit and does not inspect an installation" do
    assert {:ok, %SubInd.Client{host: "test-host", route: :local, provider: SubIndLocal.Provider}} =
             SubIndLocal.client(host_id: "test-host")

    assert {:ok, %SubInd.Client{host: host, route: :local, provider: SubIndLocal.Provider}} =
             SubIndLocal.client()

    assert host == Application.get_env(:sub_ind, :host_id, "local")

    for opts <- [
          [route: :local],
          [provider: SubIndLocal.Provider],
          [host_id: "a", host_id: "b"],
          [host_id: ""],
          [host_id: <<0>>],
          [host_id: <<255>>],
          [host_id: String.duplicate("h", 257)],
          nil,
          [:host_id]
        ] do
      assert {:error, %Error{code: :invalid_spec, stage: :route}} = SubIndLocal.client(opts)
    end
  end
end
