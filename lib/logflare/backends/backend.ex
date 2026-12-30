defmodule Logflare.Backends.Backend do
  @moduledoc false
  use TypedEctoSchema

  import Ecto.Changeset

  alias Ecto.Changeset
  alias Logflare.Alerting.AlertQuery
  alias Logflare.Backends.Adaptor
  alias Logflare.Backends.Backend
  alias Logflare.Backends.ConfigSecrets
  alias Logflare.Endpoints.EndpointQuery
  alias Logflare.Rules.Rule
  alias Logflare.Sources.Source
  alias Logflare.User

  @adaptor_mapping %{
    webhook: Adaptor.WebhookAdaptor,
    elastic: Adaptor.ElasticAdaptor,
    datadog: Adaptor.DatadogAdaptor,
    sentry: Adaptor.SentryAdaptor,
    postgres: Adaptor.PostgresAdaptor,
    bigquery: Adaptor.BigQueryAdaptor,
    loki: Adaptor.LokiAdaptor,
    clickhouse: Adaptor.ClickHouseAdaptor,
    incidentio: Adaptor.IncidentioAdaptor,
    s3: Adaptor.S3Adaptor,
    axiom: Adaptor.AxiomAdaptor,
    otlp: Adaptor.OtlpAdaptor,
    last9: Adaptor.Last9Adaptor,
    signoz: Adaptor.SigNozAdaptor,
    syslog: Adaptor.SyslogAdaptor,
    splunk: Adaptor.SplunkAdaptor,
    google_secops: Adaptor.GoogleSecOpsAdaptor
  }

  @type_labels %{
    axiom: "Axiom",
    bigquery: "BigQuery",
    clickhouse: "ClickHouse",
    datadog: "Datadog",
    elastic: "Elastic",
    google_secops: "Google SecOps",
    incidentio: "Incident.io",
    last9: "Last9",
    loki: "Loki",
    otlp: "OTLP",
    postgres: "Postgres",
    s3: "S3",
    sentry: "Sentry",
    signoz: "SigNoz",
    syslog: "Syslog",
    splunk: "Splunk",
    webhook: "Webhook"
  }

  @missing_type_labels Map.keys(@adaptor_mapping) -- Map.keys(@type_labels)

  if @missing_type_labels != [] do
    raise "missing @type_labels entries for backend types: #{inspect(@missing_type_labels)}"
  end

  typed_schema "backends" do
    field :name, :string
    field :description, :string
    field :token, Ecto.UUID, autogenerate: true
    field :type, Ecto.Enum, values: Map.keys(@adaptor_mapping)
    field :config, :map, virtual: true
    field :config_encrypted, Logflare.Ecto.EncryptedMap

    field :register_for_ingest, :boolean, virtual: true, default: true
    field :consolidated_ingest?, :boolean, virtual: true, default: false
    field :metadata, :map
    field :default_ingest?, :boolean, source: :default_ingest, default: false
    field :enabled, :boolean, default: true

    belongs_to :user, User

    has_many :rules, Rule
    has_many :endpoint_queries, EndpointQuery

    many_to_many :sources, Source, join_through: "sources_backends"

    many_to_many :alert_queries, AlertQuery,
      join_through: "alert_queries_backends",
      on_replace: :delete

    timestamps()
  end

  def adaptor_mapping, do: @adaptor_mapping

  @doc """
  Human-readable label for a backend type.
  """
  @spec type_label(atom()) :: String.t()
  def type_label(type) when is_atom(type), do: Map.fetch!(@type_labels, type)

  @doc """
  All backend types with their labels, sorted by label. Suitable for form selects.
  """
  @spec types_with_labels() :: [{String.t(), atom()}]
  def types_with_labels do
    @type_labels
    |> Enum.map(fn {type, label} -> {label, type} end)
    |> Enum.sort()
  end

  def changeset(backend, attrs, opts \\ []) do
    backend
    |> cast(attrs, [:type, :config, :name, :description, :metadata, :default_ingest?])
    |> validate_required([:user_id, :type, :config, :name])
    |> validate_inclusion(:type, Map.keys(@adaptor_mapping))
    |> validate_config()
    |> protect_admin_config(:query_class_settings, %{}, opts)
    |> protect_admin_config(:read_cluster_overrides, [], opts)
    |> validate_default_ingest()
    |> unique_constraint(:default_ingest?,
      name: :idx_backends_default_ingest_per_user_type,
      message:
        "another backend of this type is already the default ingest backend for this account"
    )
    |> do_config_change()
  end

  @spec protect_admin_config(Changeset.t(), atom(), map() | list(), keyword()) :: Changeset.t()
  defp protect_admin_config(%Changeset{valid?: false} = changeset, _key, _empty, _opts),
    do: changeset

  defp protect_admin_config(changeset, key, empty, opts) do
    existing = changeset.data.config_encrypted
    current = admin_config_value(existing, key, empty)
    proposed = admin_config_value(get_field(changeset, :config) || existing, key, empty)
    changing_type? = get_field(changeset, :type) != changeset.data.type
    changing_config? = current != proposed or (current != empty and changing_type?)

    if changing_config? and opts[:allow_read_policy] != key do
      {field, editor} =
        case key do
          :query_class_settings -> {:"config.query_class_settings", "query-class settings"}
          :read_cluster_overrides -> {:"config.read_cluster_overrides", "read routing rules"}
        end

      add_error(changeset, field, "must be configured through the #{editor} editor")
    else
      changeset
    end
  end

  @spec admin_config_value(map() | nil, atom(), map() | list()) :: term()
  defp admin_config_value(config, key, empty) when is_map(config),
    do: Map.get(config, key) || Map.get(config, Atom.to_string(key)) || empty

  defp admin_config_value(_config, _key, empty), do: empty

  # temp function
  defp do_config_change(%Changeset{changes: %{config: config}} = changeset) do
    changeset
    |> put_change(:config_encrypted, config)
    |> delete_change(:config)
  end

  defp do_config_change(changeset), do: changeset

  # common config validation function
  defp validate_config(%{valid?: true} = changeset) do
    type = Changeset.get_field(changeset, :type)
    mod = adaptor_mapping()[type]
    {submitted, existing_config} = config_to_merge(changeset, type)

    with %{} = submitted <- submitted,
         config = ConfigSecrets.restore(submitted, mod, existing_config),
         %{valid?: true} = merged_cs <-
           mod
           |> Adaptor.cast_and_validate_config(config, existing_config)
           |> ConfigSecrets.validate_destination(mod, submitted, existing_config)
           |> ConfigSecrets.validate_redacted(mod, config, existing_config) do
      Changeset.put_change(changeset, :config, Ecto.Changeset.apply_changes(merged_cs))
    else
      nil ->
        changeset

      %{valid?: false, errors: errors} ->
        Enum.reduce(errors, changeset, fn {key, {msg, opts}}, cs ->
          Changeset.add_error(cs, :"config.#{key}", msg, opts)
        end)
    end
  end

  defp validate_config(changeset), do: changeset

  # The config of one type means nothing to another, so a new type starts without it.
  @spec config_to_merge(Changeset.t(), atom()) :: {map() | nil, map()}
  defp config_to_merge(%Changeset{data: %{type: current}} = changeset, type)
       when current not in [nil, type],
       do: {changeset.params["config"] || %{}, %{}}

  defp config_to_merge(changeset, _type),
    do: {get_change(changeset, :config), changeset.data.config_encrypted || %{}}

  defp validate_default_ingest(%Changeset{changes: %{default_ingest?: true}} = changeset) do
    type = get_field(changeset, :type)
    backend = %Backend{type: type}

    if Adaptor.default_ingest_capable?(backend) do
      changeset
    else
      add_error(
        changeset,
        :default_ingest?,
        "Backend type #{type} does not support default ingest"
      )
    end
  end

  defp validate_default_ingest(changeset), do: changeset

  @spec child_spec(Source.t(), Backend.t()) :: map()
  defdelegate child_spec(source, backend), to: Adaptor

  # secrets redacting for json encoding
  defimpl Jason.Encoder, for: __MODULE__ do
    def encode(value, opts) do
      type = value.type

      adaptor = Backend.adaptor_mapping()[type]

      values =
        value
        |> Map.put(:config, value.config_encrypted)
        |> Map.take([
          :name,
          :token,
          :description,
          :type,
          :id,
          :config,
          :metadata,
          :default_ingest?,
          :inserted_at,
          :updated_at
        ])
        |> Map.update(:config, %{}, fn config ->
          config
          |> atomize_keys()
          |> adaptor.redact_config()
        end)

      Jason.Encode.map(values, opts)
    end

    # `config_encrypted` round-trips through JSON encryption/decryption, so
    # decrypted config maps come back with string keys instead of the atom
    # keys used when the config was cast/validated. Adaptors' `redact_config/1`
    # callbacks always operate on atom keys, so normalize here first.
    defp atomize_keys(config) when is_map(config) do
      Map.new(config, fn
        {key, value} when is_binary(key) -> {String.to_existing_atom(key), value}
        {key, value} -> {key, value}
      end)
    end
  end
end
