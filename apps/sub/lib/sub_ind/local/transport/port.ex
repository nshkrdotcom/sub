defmodule SubInd.Local.Transport.Port do
  @moduledoc false
  @behaviour SubCore.Transport.Adapter
  alias SubCore.Host.ControlBridge

  def open(path, arguments, controller, deadline, ownership) do
    with {:ok, conn} <- ControlBridge.open(path, arguments, controller, deadline, ownership),
         do: adopt(conn, controller)
  end

  @impl true
  def adopt(%{port: port, bridge_owner: owner, bridge_ref: ticket} = conn, controller)
      when is_port(port) and is_pid(owner) and is_reference(ticket) do
    {:ok, conn |> Map.put(:transport, __MODULE__) |> Map.put(:controller, controller)}
  end

  def adopt(_, _), do: {:error, :not_owner}

  @impl true
  def send_frame(%{send_deadline: deadline} = conn, frame, _),
    do: ControlBridge.send_frame(conn, frame, deadline)

  @impl true
  def normalize(%{port: port}, {port, {:data, bytes}}), do: {:data, bytes}
  def normalize(%{port: port}, {port, {:exit_status, status}}), do: {:closed, status}
  def normalize(%{port: port}, {port, :eof}), do: {:closed, :stdout_eof}
  def normalize(%{port: port}, {:EXIT, port, reason}), do: {:closed, reason}
  def normalize(_, _), do: :ignore

  @impl true
  def rearm(_), do: :ok

  @impl true
  def close(conn), do: ControlBridge.retire(conn)
end
