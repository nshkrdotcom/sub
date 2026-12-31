defmodule SubInd.Local.Transport.Port do
  @moduledoc false
  @behaviour SubCore.Transport.Adapter
  alias SubCore.Host.NativeCommand

  def open(path, arguments, controller) do
    with {:ok, conn} <- NativeCommand.open_port(path, arguments, controller),
         do: adopt(conn, controller)
  end

  @impl true
  def adopt(%{port: port} = conn, controller) do
    # NativeCommand opens a linked Port in this process. Never transfer its
    # lifetime to the Session; Connection owns it through handshake and close.
    if Port.info(port, :connected) == {:connected, self()} do
      {:ok, conn |> Map.put(:transport, __MODULE__) |> Map.put(:controller, controller)}
    else
      close(conn)
      {:error, :not_owner}
    end
  end

  @impl true
  def send_frame(%{port: port}, frame, _) do
    if Port.command(port, frame, [:nosuspend]), do: :ok, else: {:error, :busy}
  rescue
    ArgumentError -> {:error, :closed}
  end

  @impl true
  def normalize(%{port: port}, {port, {:data, bytes}}), do: {:data, bytes}
  def normalize(%{port: port}, {port, {:exit_status, status}}), do: {:closed, status}
  def normalize(%{port: port}, {port, :eof}), do: {:closed, :stdout_eof}
  def normalize(%{port: port}, {:EXIT, port, reason}), do: {:closed, reason}
  def normalize(_, _), do: :ignore

  @impl true
  def rearm(_), do: :ok

  @impl true
  def close(%{port: port}) do
    Port.close(port)
    :ok
  rescue
    ArgumentError -> :ok
  end
end
