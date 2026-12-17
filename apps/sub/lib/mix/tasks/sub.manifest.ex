defmodule Mix.Tasks.Sub.Manifest do
  use Mix.Task
  use Boundary, classify_to: Sub.Mix
  alias Sub.Mix.Native
  @shortdoc "Generate the release manifest from qualified, signed target binaries"

  @impl true
  def run(args) do
    if System.get_env("SUB_DEV_SIGNING") == "required",
      do: Mix.raise("release staging must run outside the personal development signing session")

    {opts, [], []} =
      OptionParser.parse(args, strict: [assets: :string, output: :string, tag: :string])

    assets = Path.expand(opts[:assets] || Mix.raise("--assets is required"))
    output = Path.expand(opts[:output] || Mix.raise("--output is required"))
    tag = opts[:tag] || Mix.raise("--tag is required")
    version = Native.version()
    unless tag == "v#{version}", do: Mix.raise("release tag must match package version")
    commit = git!("HEAD")

    unless Regex.match?(~r/^[a-f0-9]{40}$/, commit) and
             git!("refs/tags/#{tag}^{commit}") == commit,
           do: Mix.raise("release tag must identify the checked-out commit")

    targets =
      Map.new(Native.targets(), fn target ->
        name = Native.asset_name(target)
        path = Path.join(assets, name)

        with {:ok, %File.Stat{type: :regular, size: size}} when size in 1..(64 * 1024 * 1024)//1 <-
               File.lstat(path),
             {:ok, binary} when byte_size(binary) == size <- File.read(path) do
          asset = %{
            "name" => name,
            "sha256" => Native.digest(binary),
            "size" => size,
            "url" => "https://github.com/nshkrdotcom/sub/releases/download/#{tag}/#{name}"
          }

          {target, %{"status" => "qualified", "guardian" => asset}}
        else
          _ -> Mix.raise("missing or invalid qualified asset: #{name}")
        end
      end)

    manifest = %{
      "schema" => 1,
      "package_version" => version,
      "protocol_major" => 1,
      "source_commit" => commit,
      "targets" => targets
    }

    Enum.each(Native.targets(), &Native.entry!(manifest, &1))
    File.write!(output, JSON.encode!(manifest) <> "\n", [:binary, :exclusive])
    Mix.shell().info("Wrote release manifest for #{tag} at #{commit}")
  end

  defp git!(ref) do
    case System.cmd("git", ["rev-parse", "--verify", ref],
           cd: Native.root(),
           stderr_to_stdout: true
         ) do
      {value, 0} -> String.trim(value)
      _ -> Mix.raise("cannot verify release source tag")
    end
  end
end
