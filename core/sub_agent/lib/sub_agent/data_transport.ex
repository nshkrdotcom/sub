defmodule SubAgent.DataTransport do
  @moduledoc false
  @behaviour SubCore.Transport.DataAdapter
  alias SubCore.Contract.Error
  alias SubCore.Wire.DataBinding
  alias SubAgent.{Exchange, TLS}

  @impl true
  def open(%{binding: binding, client: client} = options, controller) do
    with true <- SubAgent.route?(client.route),
         true <- binding.offer["endpoint"] == SubAgent.data_endpoint(client.route),
         {:ok, namespace} <- Base.decode16(binding.offer["namespace_id"], case: :lower) do
      fields =
        DataBinding.hello(binding)
        |> Map.drop(["host_id", "namespace_id"])
        |> Map.put("pair_id", binding.offer["pair_id"])

      expected =
        Map.take(
          binding.offer,
          ~w(host_id namespace_id pair_id control_attachment_epoch data_generation)
        )

      Exchange.exchange(
        client,
        :data,
        namespace,
        fields,
        options[:trace],
        binding.deadline,
        binding.deadline,
        fn socket, value, _at, _call ->
          with true <- value == expected,
               :ok <- :ssl.controlling_process(socket, self()),
               :ok <- :ssl.setopts(socket, packet_size: 4096, active: false) do
            {:ok, value,
             %{
               port: socket,
               adapter: :tls,
               controller: controller,
               request: 0,
               epoch: binding.offer["control_attachment_epoch"],
               subject: binding.subject,
               event_pending: nil
             }}
          else
            _ -> {:error, Error.new(:protocol_mismatch, :data, :reconcile)}
          end
        end,
        :data
      )
      |> case do
        {:ok, _, conn} -> {:ok, conn}
        {:error, _} = error -> error
      end
    else
      _ -> {:error, Error.new(:invalid_spec, :data, :safe, %{effect: :not_applied})}
    end
  end

  @impl true
  def send_frame(%{port: socket}, bytes, left) do
    with :ok <- TLS.timeout(socket, left), do: TLS.send_bytes(socket, bytes)
  end

  @impl true
  def rearm(%{port: socket}), do: :ssl.setopts(socket, active: :once)
  @impl true
  def ready(%{port: socket}),
    do: :ssl.setopts(socket, packet_size: SubCore.Wire.Frame.packet_limit(:data))

  @impl true
  def normalize(%{port: socket}, {:ssl, socket, bytes}), do: {:data, bytes}
  def normalize(%{port: socket}, {:ssl_closed, socket}), do: {:closed, :closed}
  def normalize(%{port: socket}, {:ssl_error, socket, error}), do: {:closed, error}
  def normalize(_, _), do: :ignore
  @impl true
  def retire(%{port: socket}) do
    case TLS.close_socket(socket) do
      :ok -> :disposed
      # A finite close timeout is a logical outcome, not physical retirement.
      # The original data owner remains charged if OTP cannot confirm close.
      _ -> :pending
    end
  end
end
