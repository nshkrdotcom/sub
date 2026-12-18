defmodule Sub.Transport.PortClient do
  @moduledoc false
  use GenServer
  @behaviour Sub.Contract.Transport
  alias Sub.Contract.Error
  @impl true
  def connect(owner, %{path: path, args: args}) do
    case GenServer.start(__MODULE__, {owner, path, args}) do
      {:ok, pid} -> {:ok, pid}
      {:error, _} -> {:error, Error.new(:artifact_missing, :transport)}
    end
  end

  @impl true
  def send_frame(pid, frame) do
    GenServer.call(pid, {:send, frame}, 5000)
  catch
    :exit, _ -> {:error, :closed}
  end

  @impl true
  def close(pid) do
    GenServer.stop(pid, :normal, 5000)
  catch
    :exit, _ -> :ok
  end

  @impl true
  def info(pid), do: %{transport: :port, connected?: Process.alive?(pid)}
  @impl true
  def init({owner, path, args}) do
    Process.flag(:trap_exit, true)
    mon = Process.monitor(owner)

    # On Windows OTP may report process exit before delivering the final
    # pending stdout read. Actual pipe EOF, not process exit, ends this stream.
    # Workload exit status is carried by the native protocol on both platforms.
    platform_options =
      if match?({:win32, _}, :os.type()),
        do: [:eof, :overlapped_io],
        else: [:exit_status]

    port =
      Port.open(
        {:spawn_executable, String.to_charlist(path)},
        platform_options ++
          [
            :binary,
            {:packet, 4},
            :use_stdio,
            :hide,
            env: Sub.Transport.Artifacts.helper_env(),
            args: Enum.map(args, &String.to_charlist/1)
          ]
      )

    {:ok, %{owner: owner, monitor: mon, port: port}}
  rescue
    _ -> {:stop, :artifact_missing}
  end

  @impl true
  def handle_call({:send, frame}, _from, s) do
    result = if Port.command(s.port, frame, [:nosuspend]), do: :ok, else: {:error, :busy}
    {:reply, result, s}
  rescue
    ArgumentError -> {:reply, {:error, :closed}, s}
  end

  @impl true
  def handle_info({port, {:data, data}}, %{port: port} = s) when byte_size(data) <= 262_144 do
    send(s.owner, {:transport, self(), {:frame, data}})
    {:noreply, s}
  end

  def handle_info({port, :eof}, %{port: port} = s) do
    send(s.owner, {:transport, self(), {:down, :stdout_eof}})
    {:stop, :normal, s}
  end

  def handle_info({port, {:exit_status, status}}, %{port: port} = s) do
    send(s.owner, {:transport, self(), {:down, status}})
    {:stop, :normal, s}
  end

  def handle_info({:EXIT, port, _}, %{port: port} = s) do
    send(s.owner, {:transport, self(), {:down, :closed}})
    {:stop, :normal, s}
  end

  def handle_info({:DOWN, mon, :process, _, _}, %{monitor: mon} = s), do: {:stop, :normal, s}

  def handle_info({port, {:data, _}}, %{port: port} = s) do
    send(s.owner, {:transport, self(), {:down, :oversize}})
    {:stop, :normal, s}
  end

  @impl true
  def terminate(_, s) do
    Port.close(s.port)
    :ok
  rescue
    # The external process can exit between observing and closing its port.
    ArgumentError -> :ok
  end
end
