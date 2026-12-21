defmodule Sub.Core.Validate do
  @moduledoc false
  alias SubCore.Contract.{Error}
  alias Sub.Contract.{SpawnSpec}

  alias SubCore.Parameters
  import SubCore.Parameters, only: [compact: 1, request_options: 2]
  @direct_options Parameters.keys() ++ ~w(owner owner_death transport timeout)a
  @run_keys ~w(cwd env env_mode launcher containment)a
  def run_options(opts) do
    with true <- Keyword.keyword?(opts),
         keys = Keyword.keys(opts),
         true <- Enum.uniq(keys) == keys,
         [] <- keys -- (@run_keys ++ [:input, :timeout, :max_input_bytes, :max_output_bytes]),
         limit when limit in 0..67_108_864 <- opts[:max_input_bytes],
         cap when cap in 0..67_108_864 <- opts[:max_output_bytes],
         timeout when timeout in 1..60_000 <- opts[:timeout],
         bytes when is_binary(bytes) and byte_size(bytes) <= limit <-
           Keyword.get(opts, :input, <<>>) do
      {:ok, Keyword.take(opts, @run_keys), compact(bytes), cap, timeout}
    else
      _ -> {:error, Error.new(:invalid_spec, :validation)}
    end
  end

  def validate(executable, args, opts, ctx) do
    with {:ok, spec, digest, _} <- encode_spec(executable, args, opts, ctx),
         do: {:ok, spec, digest}
  end

  def encode_spec(executable, args, opts, ctx) do
    owner = ctx.owner
    keys = @direct_options

    with true <- Keyword.keyword?(opts) and length(opts) <= length(keys),
         true <- Enum.uniq(Keyword.keys(opts)) == Keyword.keys(opts),
         true <- Enum.all?(Keyword.keys(opts), &(&1 in keys)),
         {:ok, :port} <- transport(Keyword.get(opts, :transport, ctx.transport)),
         owner_death = Keyword.get(opts, :owner_death, :terminate),
         true <- owner_death in [:detach, :terminate],
         true <-
           is_pid(Keyword.get(opts, :owner, owner)) or
             is_nil(Keyword.get(opts, :owner, owner)),
         {:ok, native, digest, encoded} <- Parameters.native(executable, args, opts, ctx) do
      {:ok,
       %SpawnSpec{
         session_id: compact(Keyword.get(opts, :session_id, ctx.id) || ctx.id),
         lifetime: :terminate_on_vm_exit,
         owner: Keyword.get(opts, :owner, owner),
         owner_death: owner_death,
         native: native
       }, digest, encoded}
    else
      {:error, %Error{} = error} -> {:error, error}
      _ -> {:error, Error.new(:invalid_spec, :validation)}
    end
  end

  def operation(op) when op in [:start, :detach], do: {:ok, op}

  def operation({:attach, opts}) do
    with {:ok, opts} <- request_options(opts, [:owner, :timeout]), do: {:ok, {:attach, opts}}
  end

  def operation(op), do: Parameters.operation(op)

  def options(:capabilities, opts) do
    case opts do
      [] -> {:ok, []}
      [transport: :port] -> {:ok, opts}
      _ -> {:error, Error.new(:invalid_spec, :transport_selection)}
    end
  end

  def options(kind, opts), do: Parameters.options(kind, opts)
  defp transport(:port), do: {:ok, :port}
  defp transport(_), do: {:error, Error.new(:invalid_spec, :transport_selection)}

  @default_capacity %{bytes: 2 * 1024 * 1024 * 1024, max_active: 32, max_records: 256}
  @reservation 64 * 1024 * 1024

  def capacity(nil), do: {:ok, @default_capacity}

  def capacity(m) when is_map(m) do
    with true <- Enum.all?(Map.keys(m), &(&1 in [:bytes, :max_active, :max_records])),
         %{bytes: bytes, max_active: active, max_records: records} = policy <-
           Map.merge(@default_capacity, m),
         true <- is_integer(active) and is_integer(records) and is_integer(bytes),
         true <- active >= 1 and active <= records and records <= 1024,
         true <- bytes >= active * @reservation and bytes <= records * @reservation do
      {:ok, policy}
    else
      _ -> {:error, Error.new(:invalid_spec, :validation, :never, %{field: :namespace_capacity})}
    end
  end

  def capacity(_),
    do: {:error, Error.new(:invalid_spec, :validation, :never, %{field: :namespace_capacity})}
end
