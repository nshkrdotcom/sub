defmodule Sub.Mix.Native do
  @moduledoc false
  @max_bytes 64 * 1024 * 1024
  @targets ~w(x86_64-unknown-linux-gnu x86_64-pc-windows-msvc)
  def targets, do: @targets
  def root, do: Mix.Project.project_file() |> Path.expand() |> Path.dirname()
  def priv, do: Path.join(Mix.Project.app_path(), "priv") |> Path.expand()
  def version, do: Mix.Project.config()[:version]

  def mode do
    checkout = File.regular?(Path.expand("../../native/crates/fixture/Cargo.toml", root()))
    configured = System.get_env("SUB_NATIVE_MODE")

    cond do
      checkout and Mix.env() == :test and configured not in [nil, "source"] ->
        Mix.raise("checkout tests require SUB_NATIVE_MODE=source")

      configured in ["source", "precompiled"] ->
        configured

      not is_nil(configured) ->
        Mix.raise("SUB_NATIVE_MODE must be source or precompiled")

      checkout and Mix.env() in [:dev, :test] ->
        "source"

      true ->
        "precompiled"
    end
  end

  def target! do
    arch = List.to_string(:erlang.system_info(:system_architecture))

    target =
      case {:os.type(), :erlang.system_info(:wordsize)} do
        {{:win32, _}, 8} ->
          if String.contains?(arch, ["x86_64", "amd64"]), do: "x86_64-pc-windows-msvc"

        {{:unix, :linux}, 8} ->
          if String.starts_with?(arch, "x86_64") and not String.contains?(arch, "musl"),
            do: "x86_64-unknown-linux-gnu"

        _ ->
          nil
      end

    target || Mix.raise("unsupported native target: #{arch}")
  end

  def source! do
    Code.require_file("scripts/prerequisites.exs", root())

    case apply(Sub.Dev.Prerequisites, :check, [:source_build, %{}]) do
      {:ok, report} ->
        target = target!()

        if report.target != target or System.get_env("SUB_TARGET", target) != target,
          do: Mix.raise("source target does not match running BEAM")

        workspace = report.workspace
        lock = Path.join(workspace, "Cargo.lock")
        cargo = fn args -> cargo!(report, args) end

        unless File.regular?(lock) do
          if not File.regular?(Path.join(workspace, "crates/fixture/Cargo.toml")),
            do: Mix.raise("packaged source must contain Cargo.lock")

          Mix.shell().info(
            "Generating initial Cargo.lock from actual dependency resolution; commit this lockfile"
          )

          cargo.(["generate-lockfile"])
        end

        packages =
          if Mix.env() == :test and
               File.regular?(Path.join(workspace, "crates/fixture/Cargo.toml")),
             do: ["-p", "subd", "-p", "sub-fixture"],
             else: ["-p", "subd"]

        signing = report.signing
        target_dir = if signing, do: signing.target_dir, else: Path.join(workspace, "target")
        target_args = if signing, do: ["--target-dir", target_dir], else: []
        cargo.(["build", "--release", "--locked", "--target", target] ++ target_args ++ packages)
        base = Path.join([target_dir, target, "release"])
        suffix = if String.contains?(target, "windows"), do: ".exe", else: ""
        guardian = Path.join(base, "subd" <> suffix)
        fixture_source = Path.join(base, "sub-fixture" <> suffix)
        verify_development_artifact!(signing, guardian)
        if length(packages) == 4, do: verify_development_artifact!(signing, fixture_source)
        provenance = if signing, do: "source-development-signed", else: "source"
        install!(File.read!(guardian), target, provenance, signing)

        if length(packages) == 4 do
          fixture = Path.join([priv(), "test-fixtures", "sub-fixture" <> suffix])
          File.mkdir_p!(Path.dirname(fixture))
          File.cp!(fixture_source, fixture)

          if File.read!(fixture) != File.read!(fixture_source),
            do: Mix.raise("native fixture copy mismatch")

          verify_development_artifact!(signing, fixture)
          executable!(fixture)
        end

      {:error, reason} ->
        Mix.raise("sub source prerequisites: #{reason}")
    end
  end

  defp verify_development_artifact!(nil, _), do: :ok

  defp verify_development_artifact!(signing, path) do
    case apply(Sub.Dev.Prerequisites, :verify_artifact, [signing, path]) do
      :ok -> :ok
      {:error, reason} -> Mix.raise(reason)
    end
  end

  def cargo!(report, args) do
    offline =
      if System.get_env("SUB_OFFLINE") in ["1", "true"] and "--offline" not in args,
        do: ["--offline"],
        else: []

    [command | rest] = args

    {_, code} =
      System.cmd(report.rustup, ["run", report.toolchain, "cargo", command] ++ offline ++ rest,
        cd: report.workspace,
        into: IO.stream(:stdio, :line),
        stderr_to_stdout: true,
        env: [{"RUSTUP_AUTO_INSTALL", "0"}]
      )

    if code != 0, do: Mix.raise("Cargo #{command} failed with exit status #{code}")
  end

  def manifest!(path \\ Path.join(root(), "priv/native-manifest.json")) do
    case File.read(path) do
      {:ok, raw} ->
        case JSON.decode(raw) do
          {:ok,
           %{
             "schema" => 1,
             "package_version" => v,
             "protocol_major" => 1,
             "source_commit" => commit,
             "targets" => targets
           } = m}
          when is_map(targets) ->
            unless v == version() and is_binary(commit) and
                     Regex.match?(~r/^[a-f0-9]{40}$/, commit),
                   do: Mix.raise("invalid native manifest identity")

            m

          _ ->
            Mix.raise("invalid native artifact manifest")
        end

      _ ->
        Mix.raise("native release manifest absent; a checkout requires SUB_NATIVE_MODE=source")
    end
  end

  def entry!(manifest, target) do
    case get_in(manifest, ["targets", target]) do
      %{
        "status" => "qualified",
        "guardian" => %{"name" => name, "sha256" => hash, "size" => size, "url" => url} = asset
      } ->
        expected = asset_name(target)

        expected_url =
          "https://github.com/nshkrdotcom/sub/releases/download/v#{version()}/#{expected}"

        unless target in @targets and name == expected and is_integer(size) and
                 size in 1..@max_bytes and is_binary(hash) and
                 Regex.match?(~r/^[a-f0-9]{64}$/, hash) and url == expected_url,
               do: Mix.raise("invalid artifact descriptor for #{target}")

        asset

      _ ->
        Mix.raise("no qualified executable for #{target}")
    end
  end

  def asset_name(target) do
    suffix = if String.contains?(target, "windows"), do: ".exe", else: ""
    "subd-#{version()}-#{target}#{suffix}"
  end

  def fetch!(target) do
    asset = manifest!() |> entry!(target)

    cached = cache_path(target, asset)
    bundled = Path.join([root(), "priv/artifacts", asset["name"]])

    cond do
      present?(bundled) ->
        verify!(bundled, asset)

      present?(cached) ->
        verify!(cached, asset)

      System.get_env("SUB_OFFLINE") in ["1", "true"] ->
        Mix.raise("offline mode: preseed the exact artifact in #{cached}")

      true ->
        download!(asset, cached)
        verify!(cached, asset)
    end
  end

  # A broken link or unreadable object is not a missing cache entry. Fail
  # closed in verify! instead of downloading or replacing it.
  defp present?(path) do
    case File.lstat(path) do
      {:error, :enoent} -> false
      _ -> true
    end
  end

  defp cache_path(target, asset) do
    cache =
      System.get_env("SUB_NATIVE_CACHE") ||
        Path.join(:filename.basedir(:user_cache, ~c"sub") |> to_string(), "native")

    Path.join([cache, version(), target, asset["sha256"], asset["name"]])
  end

  def prefetch!(target) do
    asset = manifest!() |> entry!(target)
    binary = fetch!(target)
    cached = cache_path(target, asset)

    unless present?(cached) do
      File.mkdir_p!(Path.dirname(cached))
      if not match?({:win32, _}, :os.type()), do: File.chmod!(Path.dirname(cached), 0o700)

      try do
        atomic!(cached, binary)
      rescue
        error in File.Error ->
          unless present?(cached), do: reraise(error, __STACKTRACE__)
      end
    end

    verify!(cached, asset)
  end

  def verify!(path, %{"size" => size, "sha256" => hash}) do
    with {:ok, %File.Stat{type: :regular, size: ^size}} <- File.lstat(path),
         {:ok, binary} <- File.read(path),
         true <- digest(binary) == hash do
      binary
    else
      _ -> Mix.raise("native artifact integrity failure: #{Path.basename(path)}")
    end
  end

  defp download!(asset, path) do
    Mix.ensure_application!(:ssl)
    Mix.ensure_application!(:inets)
    {:ok, _} = Application.ensure_all_started(:ssl)
    {:ok, _} = Application.ensure_all_started(:inets)
    File.mkdir_p!(Path.dirname(path))
    if not match?({:win32, _}, :os.type()), do: File.chmod!(Path.dirname(path), 0o700)
    temp = path <> "." <> Base.url_encode64(:crypto.strong_rand_bytes(12), padding: false)

    opts = [
      timeout: 60_000,
      connect_timeout: 10_000,
      autoredirect: false,
      ssl: [
        verify: :verify_peer,
        cacerts: :public_key.cacerts_get(),
        customize_hostname_check: [match_fun: :public_key.pkix_verify_hostname_match_fun(:https)]
      ]
    ]

    try do
      fetch_response!(
        asset["url"],
        temp,
        opts,
        asset["size"],
        System.monotonic_time(:millisecond) + 60_000,
        3
      )

      verify!(temp, asset)

      case File.rename(temp, path) do
        :ok ->
          :ok

        {:error, _} ->
          verify!(path, asset)
          :ok
      end
    after
      File.rm(temp)
    end
  end

  defp fetch_response!(url, temp, opts, size, deadline, remaining) do
    uri = URI.parse(url)

    unless uri.scheme == "https" and
             uri.host in [
               "github.com",
               "release-assets.githubusercontent.com",
               "objects.githubusercontent.com"
             ] and is_nil(uri.userinfo) and uri.port in [nil, 443] and remaining >= 0 do
      Mix.raise("untrusted native artifact redirect")
    end

    if System.monotonic_time(:millisecond) >= deadline, do: Mix.raise("native download timed out")

    result =
      case :httpc.request(:get, {String.to_charlist(url), []}, opts,
             sync: false,
             stream: {:self, :once},
             body_format: :binary
           ) do
        {:ok, ref} ->
          File.open!(temp, [:write, :exclusive, :binary], fn file ->
            receive_download(ref, file, 0, size, deadline)
          end)

        _ ->
          Mix.raise("native artifact download failed")
      end

    case result do
      :ok ->
        :ok

      {:redirect, location} ->
        File.rm!(temp)

        fetch_response!(
          URI.merge(uri, location) |> URI.to_string(),
          temp,
          opts,
          size,
          deadline,
          remaining - 1
        )
    end
  end

  defp receive_download(ref, file, count, size, deadline) do
    receive do
      {:http, {^ref, :stream_start, _headers, handler}} ->
        :httpc.stream_next(handler)
        receive_download({ref, handler}, file, count, size, deadline)

      {:http, {^ref, {{_, status, _}, headers, _}}} when status in [301, 302, 303, 307, 308] ->
        case Enum.find(headers, fn {key, _} -> String.downcase(to_string(key)) == "location" end) do
          {_, location} -> {:redirect, to_string(location)}
          nil -> Mix.raise("artifact redirect lacks a location")
        end

      {:http, {^ref, {{_, status, _}, _, _}}} ->
        Mix.raise("artifact server returned HTTP #{status}")

      {:http, {^ref, {:error, _}}} ->
        Mix.raise("native download failed")

      {:http, {id, :stream, chunk}}
      when is_tuple(ref) and id == elem(ref, 0) and count + byte_size(chunk) <= size ->
        IO.binwrite(file, chunk)
        :httpc.stream_next(elem(ref, 1))
        receive_download(ref, file, count + byte_size(chunk), size, deadline)

      {:http, {id, :stream_end, _}} when is_tuple(ref) and id == elem(ref, 0) and count == size ->
        :ok

      {:http, _} ->
        Mix.raise("unexpected or oversized native artifact response")
    after
      max(deadline - System.monotonic_time(:millisecond), 0) ->
        :httpc.cancel_request(if(is_tuple(ref), do: elem(ref, 0), else: ref))
        Mix.raise("native download timed out")
    end
  end

  def install!(binary, target, provenance, signing \\ nil)
      when byte_size(binary) in 1..@max_bytes do
    hash = digest(binary)
    suffix = if String.contains?(target, "windows"), do: ".exe", else: ""
    name = "subd-#{version()}-#{target}-#{hash}#{suffix}"
    dir = Path.join(priv(), "native")
    File.mkdir_p!(dir)
    path = Path.join(dir, name)
    asset = %{"sha256" => hash, "size" => byte_size(binary)}
    unless File.exists?(path), do: atomic!(path, binary)
    verify!(path, asset)
    verify_development_artifact!(signing, path)
    executable!(path)

    case Sub.NativeCommand.run(path, ["version"], 5000) do
      {:ok, output} ->
        unless String.trim(output) == "subd #{version()} protocol 1.0",
          do: Mix.raise("native executable version mismatch")

      {:error, detail} ->
        Mix.raise("native executable version probe failed: #{inspect(detail)}")
    end

    atomic!(
      Path.join(priv(), "installed-native.json"),
      JSON.encode!(
        Map.merge(asset, %{
          "name" => name,
          "target" => target,
          "protocol_major" => 1,
          "provenance" => provenance,
          "package_version" => version()
        })
      )
    )
  end

  # Preserve a verified installed executable in a deployment-owned immutable
  # directory before replacing a release. The emitted descriptor belongs in
  # trusted runtime configuration, not in the native state namespace.
  def retain!(directory, target) do
    with {:ok, raw} <- File.read(Path.join(priv(), "installed-native.json")),
         {:ok,
          %{
            "name" => name,
            "target" => ^target,
            "package_version" => version,
            "sha256" => hash,
            "size" => size,
            "protocol_major" => 1
          } = installed} <- JSON.decode(raw),
         true <-
           is_binary(name) and name == Path.basename(name) and String.starts_with?(name, "subd-"),
         true <- is_binary(hash) and Regex.match?(~r/\A[0-9a-f]{64}\z/, hash),
         true <- is_integer(size) and size in 1..@max_bytes,
         true <- version == version() do
      binary = verify!(Path.join([priv(), "native", name]), installed)
      # The digest already selects the exact build. Do not repeat it in the
      # filename: Windows executable launch can fail on otherwise valid long
      # paths even when the filesystem APIs accepted the copy.
      filename = if target == "x86_64-pc-windows-msvc", do: "subd.exe", else: "subd"
      path = Path.join([Path.expand(directory), target, hash, filename])
      File.mkdir_p!(Path.dirname(path))
      unless present?(path), do: atomic!(path, binary)
      verify!(path, installed)
      executable!(path)

      %{
        "path" => path,
        "version" => version,
        "target" => target,
        "sha256" => hash,
        "size" => size,
        "wire_major" => 1,
        "wire_minor" => 0
      }
    else
      _ -> Mix.raise("verified installed native executable required; compile first")
    end
  end

  def digest(binary), do: Base.encode16(:crypto.hash(:sha256, binary), case: :lower)

  def executable!(path),
    do: if(not match?({:win32, _}, :os.type()), do: File.chmod!(path, 0o700), else: :ok)

  defp atomic!(path, data) do
    tmp = path <> "." <> Base.url_encode64(:crypto.strong_rand_bytes(12), padding: false)
    File.write!(tmp, data, [:binary, :exclusive])

    try do
      File.rename!(tmp, path)
    after
      File.rm(tmp)
    end
  end
end
