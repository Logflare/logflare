defmodule Logflare.Endpoints.EndpointQuery do
  @moduledoc false

  use TypedEctoSchema

  import Ecto.Changeset
  import Logflare.Utils.Guards

  alias Ecto.Changeset
  alias Logflare.Alerting
  alias Logflare.Backends
  alias Logflare.Backends.Backend
  alias Logflare.Endpoints
  alias Logflare.Endpoints.ClickHouseSqlSettings
  alias Logflare.Endpoints.FilesystemCachePolicy
  alias Logflare.ManagedBy
  alias Logflare.SingleTenant
  alias Logflare.Sql
  alias Logflare.User
  alias Logflare.Utils.LoggerMetadata

  @sql_languages [:bq_sql, :ch_sql, :pg_sql]

  @version_snapshot_fields [
    :name,
    :query,
    :description,
    :language,
    :source_mapping,
    :filesystem_cache_policy,
    :sandboxable,
    :cache_duration_seconds,
    :proactive_requerying_seconds,
    :max_limit,
    :enable_auth,
    :redact_pii,
    :enable_dynamic_reservation,
    :labels,
    :backend_id
  ]

  @derive {Jason.Encoder,
           only: [
             :id,
             :token,
             :description,
             :name,
             :query,
             :language,
             :source_mapping,
             :filesystem_cache_policy,
             :sandboxable,
             :cache_duration_seconds,
             :proactive_requerying_seconds,
             :max_limit,
             :enable_auth,
             :labels,
             :redact_pii,
             :enable_dynamic_reservation,
             :backend_id,
             :managed_by,
             :managed_by_url
           ]}
  typed_schema "endpoint_queries" do
    field(:token, Ecto.UUID, autogenerate: true)
    field(:name, :string)
    field(:query, :string)
    field(:description, :string)
    field(:language, Ecto.Enum, values: [:bq_sql, :ch_sql, :lql, :pg_sql], default: :bq_sql)
    field(:source_mapping, :map)
    field(:sandboxable, :boolean)
    field(:cache_duration_seconds, :integer, default: 3_600)
    field(:proactive_requerying_seconds, :integer, default: 1_800)
    field(:max_limit, :integer, default: 1_000)
    field(:enforced_clickhouse_settings, :map, default: %{})
    field(:filesystem_cache_policy, :map)
    field(:enable_auth, :boolean, default: true)
    field(:redact_pii, :boolean, default: false)
    field(:enable_dynamic_reservation, :boolean, default: false)
    field(:labels, :string)
    field(:managed_by, :string)
    field(:managed_by_url, :string)
    field(:parsed_labels, :map, virtual: true)
    field(:metrics, :map, virtual: true)
    field(:version_number, :integer, virtual: true)
    field(:backend_type_snapshot, :any, virtual: true)

    belongs_to(:user, User)
    belongs_to(:backend, Backend)

    timestamps()
  end

  defmodule Metrics do
    @moduledoc false
    use TypedEctoSchema

    embedded_schema do
      field(:cache_count, :integer)
    end
  end

  @spec version_snapshot_fields() :: [atom()]
  def version_snapshot_fields, do: @version_snapshot_fields

  @spec version_snapshot(Changeset.t() | t()) :: map()
  def version_snapshot(%Changeset{} = changeset) do
    changeset
    |> Changeset.apply_changes()
    |> Map.take(@version_snapshot_fields)
  end

  def version_snapshot(%__MODULE__{} = query) do
    Map.take(query, @version_snapshot_fields)
  end

  @spec version_snapshot_attrs(map()) :: map()
  def version_snapshot_attrs(snapshot) when is_map(snapshot) do
    fields =
      Enum.filter(@version_snapshot_fields, fn field ->
        Map.has_key?(snapshot, Atom.to_string(field))
      end)

    snapshot
    |> from_version_snapshot()
    |> Map.take([:filesystem_cache_policy | fields])
  end

  @spec from_version_snapshot(map()) :: t()
  def from_version_snapshot(snapshot) when is_map(snapshot) do
    %__MODULE__{}
    |> Changeset.cast(snapshot, @version_snapshot_fields)
    |> Changeset.apply_changes()
  end

  @doc false
  def changeset(query, attrs) do
    query
    |> cast(attrs, [
      :name,
      :token,
      :query,
      :sandboxable,
      :cache_duration_seconds,
      :proactive_requerying_seconds,
      :max_limit,
      :enable_auth,
      :redact_pii,
      :enable_dynamic_reservation,
      :filesystem_cache_policy,
      :language,
      :description,
      :backend_id,
      :labels
    ])
    |> ManagedBy.cast_and_validate(attrs)
    |> infer_language_from_backend()
    |> FilesystemCachePolicy.validate()
    |> validate_required([:name, :query, :language])
  end

  def update_by_user_changeset(query, attrs) do
    query
    |> cast(attrs, [
      :name,
      :token,
      :query,
      :sandboxable,
      :cache_duration_seconds,
      :proactive_requerying_seconds,
      :max_limit,
      :enable_auth,
      :redact_pii,
      :enable_dynamic_reservation,
      :filesystem_cache_policy,
      :language,
      :description,
      :backend_id,
      :labels
    ])
    |> ManagedBy.cast_and_validate(attrs)
    |> infer_language_from_backend()
    |> validate_sql_language()
    |> validate_language_runs_on_backend()
    |> revalidate_query_on_language_change()
    |> validate_query(:query)
    |> validate_sandboxable_clickhouse_query()
    |> FilesystemCachePolicy.validate()
    |> default_validations()
    |> update_source_mapping()
  end

  def default_validations(changeset) do
    changeset
    |> validate_required([:name, :query, :user, :language])
    |> unique_constraint(:name, name: :endpoint_queries_name_index)
    |> unique_constraint(:token)
    |> validate_number(:max_limit, greater_than: 0, less_than: 10_001)
  end

  def validate_query(changeset, field) when is_atom_value(field) do
    language = Changeset.get_field(changeset, :language, :bq_sql)
    user = get_field(changeset, :user)
    endpoint_name = get_field(changeset, :name)

    # TODO abstract out to separate Query context

    queries =
      if user do
        endpoints =
          Endpoints.list_endpoints_by(user_id: user.id)
          |> Enum.filter(&(&1.id != endpoint_name))

        alerts = Alerting.list_alert_queries_by_user_id(user.id)
        endpoints ++ alerts
      else
        []
      end

    validate_change(changeset, field, fn field, value ->
      validate_query_change(language, user, queries, field, value)
    end)
  end

  @spec validate_sandboxable_clickhouse_query(Changeset.t()) :: Changeset.t()
  defp validate_sandboxable_clickhouse_query(
         %Changeset{valid?: true, changes: changes} = changeset
       )
       when is_map_key(changes, :query) or is_map_key(changes, :sandboxable) or
              is_map_key(changes, :language) do
    with :ch_sql <- get_field(changeset, :language),
         true <- get_field(changeset, :sandboxable),
         query when is_non_empty_binary(query) <- get_field(changeset, :query),
         {:error, message} <- ClickHouseSqlSettings.validate_sandboxed_base(query) do
      add_error(changeset, :query, message)
    else
      _ -> changeset
    end
  end

  defp validate_sandboxable_clickhouse_query(changeset), do: changeset

  @spec validate_query_change(atom(), User.t() | nil, list(), atom(), String.t()) ::
          keyword(String.t())
  defp validate_query_change(language, user, queries, field, value)
       when language in @sql_languages do
    with {:ok, expanded_query} <- Sql.expand_subqueries(language, value, queries),
         {:ok, _} <-
           Sql.transform(language, expanded_query, user, allow_clickhouse_sql_settings: true) do
      []
    else
      {:error, :database_unavailable} -> [{field, "source catalog is temporarily unavailable"}]
      {:error, error} -> [{field, error}]
    end
  end

  defp validate_query_change(_language, _user, _queries, _field, _value), do: []

  # Only update source mapping if there are no errors
  def update_source_mapping(%Changeset{errors: [], changes: %{query: query}} = changeset)
      when is_non_empty_binary(query) do
    dialect = changeset |> get_field(:language) |> Sql.to_dialect()

    case Sql.sources(query, get_field(changeset, :user), dialect: dialect) do
      {:ok, source_mapping} ->
        put_change(changeset, :source_mapping, source_mapping)

      {:error, :database_unavailable} ->
        add_error(changeset, :query, "source catalog is temporarily unavailable")

      {:error, error} ->
        add_error(changeset, :query, error)
    end
  end

  def update_source_mapping(changeset), do: changeset

  @spec map_backend_to_language(Backend.t() | nil, bigquery_sql_on_postgres :: boolean()) ::
          :bq_sql | :ch_sql | :pg_sql
  def map_backend_to_language(nil, _bigquery_sql_on_postgres), do: default_language()
  def map_backend_to_language(%Backend{type: :clickhouse}, _bigquery_sql_on_postgres), do: :ch_sql
  def map_backend_to_language(%Backend{type: :postgres}, false), do: :pg_sql
  def map_backend_to_language(_backend, _bigquery_sql_on_postgres), do: :bq_sql

  @spec validate_backend_language(:bq_sql | :ch_sql | :pg_sql | :lql, Backend.t()) ::
          :ok | {:error, String.t()}
  def validate_backend_language(:bq_sql, %Backend{type: :bigquery}), do: :ok

  def validate_backend_language(_language, %Backend{type: :bigquery}),
    do: {:error, "Only BigQuery SQL can run on a BigQuery backend"}

  def validate_backend_language(:ch_sql, %Backend{type: :clickhouse}), do: :ok

  def validate_backend_language(_language, %Backend{type: :clickhouse}),
    do: {:error, "Only ClickHouse SQL can run on a ClickHouse backend"}

  def validate_backend_language(:pg_sql, %Backend{type: :postgres}), do: :ok

  def validate_backend_language(:bq_sql, %Backend{type: :postgres}) do
    if SingleTenant.bigquery_sql_on_postgres?(), do: :ok, else: postgres_language_error()
  end

  def validate_backend_language(_language, %Backend{type: :postgres}),
    do: postgres_language_error()

  def validate_backend_language(_language, %Backend{}), do: :ok

  @spec postgres_language_error() :: {:error, String.t()}
  defp postgres_language_error,
    do: {:error, "Only PostgreSQL SQL can run on a PostgreSQL backend"}

  @spec default_language() :: :bq_sql | :pg_sql
  def default_language do
    map_backend_to_language(
      %Backend{type: SingleTenant.backend_type()},
      SingleTenant.bigquery_sql_on_postgres?()
    )
  end

  @spec infer_language_from_backend(Changeset.t()) :: Changeset.t()
  defp infer_language_from_backend(%Changeset{params: %{"language" => language}} = changeset)
       when language not in [nil, ""],
       do: changeset

  defp infer_language_from_backend(changeset) do
    changeset
    |> delete_change(:language)
    |> maybe_infer_language()
  end

  @spec maybe_infer_language(Changeset.t()) :: Changeset.t()
  defp maybe_infer_language(%Changeset{data: %{__meta__: %{state: :built}}} = changeset),
    do: put_change(changeset, :language, inferred_language(changeset))

  defp maybe_infer_language(%Changeset{changes: %{backend_id: _}} = changeset),
    do: put_change(changeset, :language, inferred_language(changeset))

  defp maybe_infer_language(changeset), do: changeset

  @spec inferred_language(Changeset.t()) :: :bq_sql | :ch_sql | :pg_sql
  defp inferred_language(changeset) do
    case get_field(changeset, :backend_id) do
      nil ->
        default_language()

      backend_id ->
        backend_id
        |> Backends.get_backend()
        |> map_backend_to_language(SingleTenant.bigquery_sql_on_postgres?())
    end
  end

  @spec validate_sql_language(Changeset.t()) :: Changeset.t()
  defp validate_sql_language(%Changeset{changes: changes} = changeset)
       when is_map_key(changes, :language) or is_map_key(changes, :query) do
    case get_field(changeset, :language) do
      language when language in @sql_languages ->
        changeset

      _other ->
        add_error(changeset, :language, "must be BigQuery SQL, ClickHouse SQL or PostgreSQL SQL")
    end
  end

  defp validate_sql_language(changeset), do: changeset

  @spec validate_language_runs_on_backend(Changeset.t()) :: Changeset.t()
  defp validate_language_runs_on_backend(%Changeset{valid?: true, changes: changes} = changeset)
       when is_map_key(changes, :language) or is_map_key(changes, :backend_id) do
    with language when language in @sql_languages <- get_field(changeset, :language),
         backend_id when is_integer(backend_id) <- get_field(changeset, :backend_id),
         %Backend{} = backend <- Backends.get_backend(backend_id),
         {:error, message} <- validate_backend_language(language, backend) do
      add_error(changeset, :language, message)
    else
      _matching_or_unassigned -> changeset
    end
  end

  defp validate_language_runs_on_backend(changeset), do: changeset

  @spec revalidate_query_on_language_change(Changeset.t()) :: Changeset.t()
  defp revalidate_query_on_language_change(%Changeset{changes: %{language: _}} = changeset),
    do: force_change(changeset, :query, get_field(changeset, :query))

  defp revalidate_query_on_language_change(changeset), do: changeset

  @doc """
  Replaces a query with latest source names.
  """
  @spec map_query_sources(__MODULE__.t()) ::
          __MODULE__.t() | {:error, String.t() | :database_unavailable}
  def map_query_sources(
        %__MODULE__{query: query, source_mapping: source_mapping, user_id: user_id} = q
      ) do
    mapped =
      LoggerMetadata.with_metadata([endpoint_id: q.id], fn ->
        Sql.source_mapping(query, user_id, source_mapping, dialect: Sql.to_dialect(q.language))
      end)

    case mapped do
      {:ok, query} ->
        Map.put(q, :query, query)

      {:error, _} = error ->
        error
    end
  end
end
