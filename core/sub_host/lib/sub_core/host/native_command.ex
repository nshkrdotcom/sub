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
        do: if(role == :data, do: [:eof, :exit_status, :overlapped_io], else: [:eof, :overlapped_io]),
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

  # One finite retained owner performs each command. A logical caller timeout
  # never closes the original Port or releases its process/pipe admission.
  def run(path, args, deadline, opts \\ []), do: execute(:native, path, args, deadline, opts)
  def run_external(path, args, deadline, opts \\ []), do: execute(:external, path, args, deadline, opts)

  defp execute(kind, path, args, deadline, opts) do
    now = System.monotonic_time(:millisecond)
    cond do
      not is_integer(deadline) or deadline <= now ->
        {:error, %{reason: :probe_timeout, effect: :not_applied}}
      not valid?(path, args, deadline, opts, now) ->
        {:error, %{reason: :probe_failed, effect: :not_applied}}
      true ->
        command = %{kind: kind, path: path, args: args, env: Keyword.get(opts, :env, []),
          controller: Keyword.get(opts, :controller), observer: observer(opts),
          limit: Keyword.get(opts, :max_bytes, if(kind == :native, do: 16_384, else: 65_536))}
        case SubCore.Host.NativeCommand.Owner.execute(command, deadline) do
          {:native_command_controller_down, reason} -> exit(reason)
          {:error, %Error{code: :timeout}} -> timeout(kind)
          {:error, %Error{code: :busy}} -> {:error, %{reason: :probe_busy, effect: :not_applied}}
          {:error, %Error{}} -> {:error, %{reason: :probe_closed, effect: :possible}}
          {:error, reason} when is_atom(reason) -> {:error, %{reason: :probe_busy, effect: :not_applied}}
          result -> result
        end
    end
  end

  defp valid?(path, args, deadline, opts, now) do
    is_binary(path) and Path.type(path) == :absolute and byte_size(path) <= 32_768 and
      not String.contains?(path, <<0>>) and is_list(args) and length(args) <= 4096 and
      Enum.all?(args, &(is_binary(&1) and not String.contains?(&1, <<0>>))) and
      Enum.reduce(args, 0, &(byte_size(&1) + &2)) <= 1_048_576 and
      Keyword.keyword?(opts) and length(opts) == length(Keyword.keys(opts) |> Enum.uniq()) and
      Keyword.get(opts, :max_bytes, 16_384) in 1..8_388_608 and deadline <= now + 86_400_000 and
      (is_nil(opts[:controller]) or is_pid(opts[:controller])) and valid_env?(Keyword.get(opts, :env, []))
  end

  defp valid_env?(env) when is_list(env) and length(env) <= 4096 do
    Enum.reduce_while(env, 0, fn
      {key, value}, total ->
        with {:ok, key} <- env_text(key),
             true <- byte_size(key) in 1..32_768 and not String.contains?(key, [<<0>>, "="]),
             {:ok, value} <- if(value == false, do: {:ok, <<>>}, else: env_text(value)),
             true <- not String.contains?(value, <<0>>) and total + byte_size(key) + byte_size(value) <= 1_048_576 do
          {:cont, total + byte_size(key) + byte_size(value)}
        else
          _ -> {:halt, :invalid}
        end
      _, _ -> {:halt, :invalid}
    end) != :invalid
  end
  defp valid_env?(_), do: false
  defp env_text(value) when is_binary(value) and byte_size(value) <= 1_048_576,
    do: if(String.valid?(value), do: {:ok, value}, else: :error)
  defp env_text(value) when is_list(value) and length(value) <= 1_048_576 do
    case :unicode.characters_to_binary(value) do
      bytes when is_binary(bytes) and byte_size(bytes) <= 1_048_576 -> {:ok, bytes}
      _ -> :error
    end
  rescue
    ArgumentError -> :error
  end
  defp env_text(_), do: :error

  defp timeout(:native), do: {:error, %{reason: :probe_timeout}}
  defp timeout(:external), do: {:error, %{reason: :probe_timeout, effect: :possible}}

  @doc false
  def obligations do
    with {:ok, {pid, _}} <- SubCore.Host.NativeCommand.Owner.connection(),
      do: GenServer.call(pid, :obligations)
  end

  if Application.compile_env(:sub_host, :native_command_test_hook, false) do
    defp observer(opts), do: Keyword.get(opts, :test_observer)
    def test_release(grant), do: GenServer.call(SubCore.Host.NativeCommand.Owner, {:test_release, grant})
    def test_state(grant), do: GenServer.call(SubCore.Host.NativeCommand.Owner, {:test_state, grant})
  else
    defp observer(_), do: nil
  end
end
