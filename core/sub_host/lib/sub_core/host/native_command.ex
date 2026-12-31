defmodule SubCore.Host.NativeCommand do
  @moduledoc false
  alias SubCore.Contract.Error
  alias SubCore.Wire.Frame

  # Keep the Port.open link: controller -> executor -> port is the custody
  # chain. The executor traps exits to distinguish port failure from controller
  # death; a hard-killed executor must still close its linked port.
  def open_port(path, args, controller, role \\ :control) do
    platform_options =
      if match?({:win32, _}, :os.type()),
        do: [:eof, :exit_status, :overlapped_io],
        else: [:exit_status]

    # A legal request can fill the default 8 KiB port queue before a stop
    # or event ACK is submitted. Allow two framed packets, keeping :nosuspend.
    packet = Frame.packet_limit(role) + 4
    limits = {packet, 2 * packet}

    port =
      Port.open(
        {:spawn_executable, String.to_charlist(path)},
        platform_options ++
          [
            :binary,
            {:packet, 4},
            {:busy_limits_port, limits},
            {:busy_limits_msgq, limits},
            :use_stdio,
            :hide,
            args: Enum.map(args, &String.to_charlist/1)
          ]
      )

    {:ok,
     %{
       port: port,
       adapter: :port,
       controller: controller,
       request: 0,
       epoch: 0,
       event_pending: nil
     }}
  rescue
    _ -> {:error, Error.new(:artifact_missing, :transport)}
  end

  # Command workers retain their original Port, bytes, process identity and
  # absolute end through actual EOF, exit status and worker DOWN. Returning a
  # timeout never retires a live process or opens replacement capacity.
  def run(path, args, deadline, opts \\ []),
    do: SubCore.Host.NativeCommand.Owner.run(:native, path, args, deadline, opts)

  def run_external(path, args, deadline, opts \\ []),
    do: SubCore.Host.NativeCommand.Owner.run(:external, path, args, deadline, opts)
end
