defmodule SubCore.Host.DataTransport do
  @moduledoc false
  @behaviour SubCore.Transport.DataAdapter
  alias SubCore.Contract.Error

  @impl true
  def open(%{binding: binding, artifact: artifact}, controller) do
    with {:ok, left} <- remaining(binding.deadline) do
      endpoint = binding.offer["endpoint"]

      result =
        if match?({:win32, _}, :os.type()) do
          with true <-
                 String.starts_with?(endpoint, "\\\\.\\pipe\\sub-v3-") and
                   String.ends_with?(endpoint, "-data"),
               :ok <- SubCore.Host.Artifact.recheck(artifact, binding.deadline),
               {:ok, remaining} <- remaining(binding.deadline) do
            SubCore.Host.NativeCommand.open_port(
              artifact.path,
              ["data-bridge", endpoint, Integer.to_string(remaining)],
              controller,
              :data
            )
          else
            {:error, %Error{} = error} -> {:error, error}
            _ -> {:error, Error.new(:invalid_spec, :data, :safe, %{effect: :not_applied})}
          end
        else
          options = [
            {:inet_backend, :inet},
            :binary,
            packet: 4,
            packet_size: 4096,
            active: false,
            send_timeout: left,
            send_timeout_close: true
          ]

          case :gen_tcp.connect({:local, String.to_charlist(endpoint)}, 0, options, left) do
            {:ok, socket} -> {:ok, %{port: socket, adapter: :socket}}
            _ -> {:error, Error.new(:unreachable, :data, :reconcile)}
          end
        end

      with {:ok, conn} <- result do
        {:ok,
         Map.merge(conn, %{
           request: 0,
           epoch: binding.offer["control_attachment_epoch"],
           subject: binding.subject,
           event_pending: nil
         })}
      end
    end
  end

  @impl true
  def send_frame(%{adapter: :port, port: port}, bytes, _) do
    if Port.command(port, bytes, [:nosuspend]), do: :ok, else: {:error, :busy}
  rescue
    _ -> {:error, :closed}
  end

  def send_frame(%{adapter: :socket, port: socket}, bytes, left) do
    with :ok <- :inet.setopts(socket, send_timeout: left), do: :gen_tcp.send(socket, bytes)
  end

  @impl true
  def rearm(%{adapter: :port}), do: :ok
  def rearm(%{adapter: :socket, port: socket}), do: :inet.setopts(socket, active: :once)
  @impl true
  def ready(%{adapter: :port}), do: :ok

  def ready(%{adapter: :socket, port: socket}),
    do: :inet.setopts(socket, packet_size: SubCore.Wire.Frame.packet_limit(:data))

  @impl true
  def normalize(%{port: socket, adapter: :socket}, {:tcp, socket, bytes}), do: {:data, bytes}
  def normalize(%{port: socket, adapter: :socket}, {:tcp_closed, socket}), do: {:closed, :closed}

  def normalize(%{port: socket, adapter: :socket}, {:tcp_error, socket, error}),
    do: {:closed, error}

  def normalize(%{port: port, adapter: :port}, {port, {:data, bytes}}), do: {:data, bytes}

  def normalize(%{port: port, adapter: :port}, {port, {:exit_status, code}}),
    do: {:exit_status, code}

  def normalize(%{port: port, adapter: :port}, {port, :eof}), do: :eof
  def normalize(%{port: port, adapter: :port}, {:EXIT, port, reason}), do: {:closed, reason}
  def normalize(_, _), do: :ignore

  @impl true
  def retire(%{adapter: :socket, port: socket}) do
    :ok = :gen_tcp.close(socket)
    :disposed
  end

  def retire(%{adapter: :port}), do: :pending

  defp remaining(at) do
    case at - System.monotonic_time(:millisecond) do
      left when left > 0 -> {:ok, left}
      _ -> {:error, Error.new(:timeout, :data, :safe, %{effect: :not_applied})}
    end
  end
end
