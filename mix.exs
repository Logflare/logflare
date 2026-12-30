defmodule Logflare.Mixfile do
  use Mix.Project

  def project do
    [
      app: :logflare,
      version: version(),
      elixir: "~> 1.4",
      elixirc_paths: elixirc_paths(Mix.env()),
      start_permanent: Mix.env() == :prod,
      aliases: aliases(),
      deps: deps(),
      dialyzer: dialyzer(),
      listeners: [Phoenix.CodeReloader],
      hex: [
        ignore_advisories: [
          # cloak AES-CTR has no fix; Logflare.Vault only configures
          # Cloak.Ciphers.AES.GCM (see vault_test.exs)
          "EEF-CVE-2026-95105"
        ]
      ],
      test_coverage: [tool: ExCoveralls],
      test_ignore_filters: [~r|test/profiling|, "test/bq_logs_search_seed.exs"],
      releases: [
        logflare: [
          version: version(),
          include_executables_for: [:unix],
          applications: [
            runtime_tools: :permanent,
            ssl: :permanent,
            opentelemetry_exporter: :permanent,
            opentelemetry: :temporary
          ]
        ]
      ]
    ]
  end

  def cli do
    [
      preferred_envs: [
        lint: :test,
        "lint.diff": :test,
        "test.only": :test,
        "test.e2e": :test,
        "test.format": :test,
        "test.compile": :test,
        "test.security": :test,
        "test.typings": :test,
        coveralls: :test,
        "coveralls.detail": :test,
        "coveralls.post": :test,
        "coveralls.html": :test
      ]
    ]
  end

  # Configuration for the OTP application.
  #
  # Type `mix help compile.app` for more information.
  def application do
    [
      mod: {Logflare.Application, []},
      extra_applications: [
        :logger,
        :runtime_tools,
        :ueberauth_github,
        :ueberauth_google,
        :ssl,
        :phoenix_html,
        :phoenix,
        :crypto,
        :os_mon
      ]
    ]
  end

  defp dialyzer do
    [
      plt_local_path: "dialyzer",
      plt_core_path: "dialyzer",
      plt_add_deps: :apps_tree,
      plt_add_apps: [:ex_unit, :mix, :phoenix_test, :phoenix_test_playwright, :playwright_ex],
      ignore_warnings: ".dialyzer_ignore.exs"
    ]
  end

  # Specifies which paths to compile per environment.
  defp elixirc_paths(:dev), do: ["lib", "priv/tasks", "test/support"]
  defp elixirc_paths(:test), do: ["lib", "test/support", "test/e2e"]
  defp elixirc_paths(_), do: ["lib", "priv/tasks"]

  defp deps do
    [
      # Phoenix stuff
      {:phoenix, "~> 1.8.0"},
      {:phoenix_html, "~> 4.0"},
      {:phoenix_html_helpers, "~> 1.0"},
      {:phoenix_live_view, "~> 1.2"},
      {:phoenix_view, "~> 2.0"},
      {:phoenix_pubsub, "~> 2.1"},
      {:phoenix_ecto, "~> 4.4"},
      {:phoenix_live_reload, "~> 1.4", only: :dev},
      {:bandit, "~> 1.8"},
      {:plug_crypto, "~> 2.2"},
      {:cors_plug, "~> 3.0"},
      {:plug_caisson, "~> 0.2.1"},

      # Oauth
      {:ueberauth_google, "~> 0.8"},
      {:ueberauth_github, github: "Logflare/ueberauth_github"},
      {:ueberauth_slack_v2, "~> 1.0"},
      {:oauth2, "~> 2.1"},

      # Oauth2 provider
      {:phoenix_oauth2_provider,
       github: "Logflare/phoenix_oauth2_provider", ref: "6a6d2778ca105adc856e67e2b512430ef00a6ac7"},
      {:ex_oauth2_provider, github: "aristamd/ex_oauth2_provider", override: true},

      # Ecto and DB
      {:postgrex, ">= 0.0.0"},
      {:gettext, "~> 1.0"},
      {:jason, "~> 1.0"},
      {:ezstd, "~> 1.0"},
      {:uuidv7, "~> 1.0"},
      {:deep_merge, "~> 1.0"},
      # poison (optional dep) still declares decimal ~> 2, but only calls Decimal functions
      # that 3.x keeps (new, from_float, round, to_string, to_integer, compare, div).
      # Drop the override once poison accepts decimal 3 or poison is gone (see :poison below).
      {:decimal, "~> 3.1 and >= 3.1.2", override: true},
      {:timex, "~> 4.0"},
      {:typed_struct, "~> 0.1", runtime: false},
      {:lqueue, "~> 1.1"},
      {:cachex, "~> 4.0"},
      {:cuckoo_filter, "~> 1.0"},
      {:ex_machina, "~> 2.3", only: [:dev, :test]},
      {:iteraptor, "~> 1.15"},
      {:decorator, "~> 1.3"},
      {:atomic_map, "~> 0.9.3"},
      {:libcluster, "~> 3.2"},
      {:map_keys, "~> 0.1.0"},
      {:observer_cli, "~> 2.0"},
      {:cloak_ecto, github: "logflare/cloak_ecto"},
      {:paper_trail, "~> 1.1.0"},

      # Parsing
      {:bertex, ">= 0.0.0"},
      {:nimble_parsec, "~> 1.4.2"},
      {:warpath, "~> 0.6"},
      {:timber_logfmt, "~> 2.0"},

      # in-app docs
      {:mdex, "~> 0.15.1"},

      # Outbound Requests
      {:inet_cidr, "~> 1.0"},
      {:castore, "~> 1.0"},
      {:finch, "~> 0.25"},
      {:mint, "~> 1.0"},
      # Required by google_gax and by the Poison.Encoder/Decoder impls of every google_api_*
      # model. Removable only together with the google_api_* packages.
      {:poison, "~> 6.0"},
      {:swoosh, "~> 1.0"},
      {:ex_twilio, "~> 0.10"},
      {:tesla, "~> 1.18 and >= 1.18.3"},

      # Concurrency and pipelines
      {:broadway, "~> 1.3"},
      {:syn, github: "Logflare/syn"},
      {:durable_buffer, github: "chasers/durable_buffer", tag: "v0.6.3"},

      # Test
      {:mix_test_watch, "~> 1.0", only: [:dev, :test], runtime: false},
      {:phoenix_test, "~> 0.14", only: :test, runtime: false},
      {:phoenix_test_playwright, "~> 0.19", only: :test, runtime: false},
      {:mimic, "~> 2.0", only: [:dev, :test]},
      {:stream_data, "~> 1.4", only: [:dev, :test]},

      # Pagination
      {:scrivener_ecto, "~> 3.1"},
      {:scrivener_list, "~> 2.1"},
      {:numerator, "~> 0.3"},

      # GCP
      {:google_api_cloud_resource_manager, "~> 0.44"},
      {:google_api_big_query, "~> 0.88.0"},
      {:google_api_iam, "~> 0.45.0"},
      {:google_api_storage, "~> 0.46"},
      {:google_api_pub_sub, "~> 0.42"},
      {:goth, github: "Logflare/goth", branch: "feat/service-account-impersonation"},
      {:google_gax, github: "Logflare/elixir-google-gax", ref: "72d94c9", override: true},

      # Ecto
      {:ecto, "~> 3.14 and >= 3.14.3"},
      {:ecto_sql, "~> 3.14"},
      {:typed_ecto_schema, "~> 0.5", runtime: false},

      # ClickHouse
      {:ch, "~> 0.9"},
      {:nimble_pool, "~> 1.0"},

      # DataFrames
      {:explorer, "~> 0.13"},

      # S3
      {:ex_aws, "~> 2.8"},
      {:ex_aws_s3, "~> 2.6"},
      {:ex_aws_sqs, "~> 3.5"},
      {:sweet_xml, "~> 0.7"},

      # Telemetry & logging
      {:telemetry, "~> 1.0"},
      {:telemetry_metrics, "~> 1.0"},
      {:telemetry_poller, "~> 1.1"},
      {:logflare_logger_backend, "~> 0.11.7"},
      {:logger_backends, "~> 1.0"},
      {:logger_json, "~> 7.0"},

      # HTML
      {:floki, "~> 0.38.0", only: [:test]},
      {:lazy_html, ">= 0.1.0", only: :test},

      # Rust NIFs
      {:rustler, "~> 0.38.0", runtime: false},

      # Frontend
      {:esbuild, "~> 0.10", runtime: Mix.env() in [:dev, :docker]},
      {:tailwind, "~> 0.5", runtime: Mix.env() in [:dev, :docker]},
      {:phoenix_live_react, "~> 0.6"},
      {:sql_fmt, "~> 0.5.0"},

      # Dev
      {:dialyxir, "~> 1.1", only: [:dev, :test], runtime: false},

      # Billing
      {:stripity_stripe, "~> 3.3"},
      {:money, "~> 1.15"},

      # Utils
      {:recase, "~> 0.9"},
      {:configcat, "~> 5.0"},
      {:ex2ms, "~> 1.7"},

      # Code quality
      {:credo, "~> 1.6", only: [:dev, :test], runtime: false},
      {:sobelow, "~> 0.19", only: [:dev, :test], runtime: false},
      {:ex_slop, "~> 0.4", only: [:dev, :test], runtime: false},
      {:ex_dna, "~> 1.5", only: [:dev, :test], runtime: false},
      {:reach, "~> 2.8", only: [:dev, :test], runtime: false},
      {:mix_audit, "~> 2.1", only: [:dev, :test], runtime: false},
      {:excoveralls, "~> 0.10", only: :test},

      # Postgres Subscribe
      {:cainophile, github: "Logflare/cainophile", ref: "438bedd"},
      {:open_api_spex, "~> 3.22"},
      # required for yaml open api generation
      {:ymlr, "~> 5.1"},
      {:grpc, "~> 1.1"},
      {:grpc_server, "~> 1.1"},
      {:protobuf, "~> 0.17.1", override: true},
      # Only the gRPC test client uses the Gun adapter; lib/ uses GRPC.Client.Adapters.Mint.
      # grpc declares gun ~> 2.7.0 as optional, hence the override to stay on 2.8.
      {:gun, "~> 2.0", only: :test, override: true},
      {:phoenix_live_dashboard, "~> 0.8"},
      {:plug_cowboy, "~> 2.0"},

      # alerts feature
      {:oban, "~> 2.24"},
      {:crontab, "~> 1.2"},

      # benchmarking
      {:benchee, "~> 1.0", only: [:dev, :test]},
      {:benchee_async, "~> 0.1.0", only: [:dev, :test]},

      # otel
      {:opentelemetry, "~> 1.3"},
      {:opentelemetry_api, "~> 1.2"},
      {:opentelemetry_exporter, "~> 1.6"},
      {:grpcbox, "~> 0.18"},
      {:opentelemetry_phoenix, "~> 2.0.0-rc.2"},
      {:opentelemetry_bandit, "~> 0.3"},
      {:otel_metric_exporter,
       git: "https://github.com/supabase/elixir-otel-metric-exporter", ref: "2190fb4"},
      {:live_monaco_editor, "~> 0.2"}
    ]
  end

  defp aliases do
    [
      setup: ["deps.get", "assets.setup", "assets.build", "ecto.setup", "ecto.seed"],
      "assets.setup": [
        "cmd --cd assets npm ci",
        "esbuild.install --if-missing",
        "tailwind.install --if-missing"
      ],
      "assets.build": ["tailwind default", "esbuild default"],
      "assets.deploy": ["tailwind default --minify", "esbuild default --minify", "phx.digest"],
      # coveralls will trigger unit tests as well
      test: ["ecto.create --quiet", &migrate_quiet/1, "test --no-start"],
      "test.only": ["test --no-start"],
      "test.watch": ["test.watch --no-start"],
      "test.compile": ["compile --warnings-as-errors"],
      "test.format": ["format --check-formatted"],
      "test.security": ["sobelow --threshold high --ignore Config.HTTPS"],
      "test.slop": ["ex_dna --max-clones 23"],
      "test.structure": [
        "reach.check --smells --strict --baseline .reach.baseline.json"
      ],
      "test.deps": ["hex.audit", "deps.audit"],
      "test.typings": ["cmd mkdir -p dialyzer", "dialyzer"],
      "test.coverage": ["coveralls"],
      "test.coverage.ci": ["coveralls.lcov"],
      "test.e2e": ["ecto.create --quiet", &migrate_quiet/1, "test --only feature"],
      lint: ["credo"],
      "lint.diff": ["credo diff main"],
      "lint.all": ["credo --strict", &lint_migrations/1],
      ci: [
        "test.compile",
        "test.format",
        "lint.all",
        "test.security",
        "test.slop",
        "test.structure"
      ],
      "ecto.seed": ["run priv/repo/seeds.exs"],
      "ecto.setup": ["ecto.create", &migrate/1],
      "ecto.reset": ["ecto.drop", "ecto.setup"],
      "ecto.rollback": [&rollback/1]
    ]
  end

  # Routes `mix ecto.migrate`/`mix ecto.rollback` through `Logflare.Repo.Migrator`,
  # so migrations honor LOGFLARE_PGLOGICAL_REPLICATE_DDL_COMMANDS_SETS in dev/test too.
  defp migrate(args) do
    Mix.Task.run("app.config")
    Mix.Task.run("ecto.migrate", inject_default_repo(args))
  end

  defp rollback(args) do
    Mix.Task.run("app.config")
    Mix.Task.run("ecto.rollback", inject_default_repo(args))
  end

  defp inject_default_repo(args) do
    if "-r" in args or "--repo" in args do
      args
    else
      repo = Logflare.Repo.Migrator.migration_repo_for(Logflare.Repo) |> inspect()
      ["-r", repo | args]
    end
  end

  defp migrate_quiet(args), do: migrate(["--quiet" | args])

  defp lint_migrations(args), do: Mix.Task.rerun("credo", ["-C", "migrations" | args])

  # Dependabot only copies files named in Code.require_file/1 or Code.eval_file/1 calls,
  # so the next line lets it fetch VERSION: Code.require_file("VERSION")
  defp version,
    do: File.read!(Path.join(__DIR__, "VERSION")) |> String.replace("\n", "") |> String.trim()
end
