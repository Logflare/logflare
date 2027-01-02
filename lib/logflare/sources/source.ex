defmodule Logflare.Sources.Source do
  @moduledoc false
  use TypedEctoSchema

  import Ecto.Changeset
  import Logflare.Utils.Guards, only: [is_non_empty_binary: 1]

  alias Logflare.Billing
  alias Logflare.Ecto.OpenEnum
  alias Logflare.Google.BigQuery.GCPConfig
  alias Logflare.ManagedBy
  alias Logflare.Users
  alias Logflare.Backends.Adaptor.BigQueryAdaptor

  @default_source_api_quota 25
  @derive {Jason.Encoder,
           only: [
             :name,
             :description,
             :service_name,
             :token,
             :id,
             :favorite,
             :webhook_notification_url,
             :api_quota,
             :slack_hook_url,
             :bigquery_table_ttl,
             :public_token,
             :bq_table_id,
             :has_rejected_events,
             :metrics,
             :notifications,
             :custom_event_message_keys,
             :backends,
             :retention_days,
             :transform_copy_fields,
             :transform_key_values,
             :transform_drop_fields,
             :bigquery_clustering_fields,
             :default_ingest_backend_enabled?,
             :notifications_every,
             :lock_schema,
             :validate_schema,
             :drop_lql_string,
             :default_search_lql,
             :suggested_keys,
             :disable_tailing,
             :bq_storage_write_api,
             :labels,
             :managed_by,
             :managed_by_url
           ]}

  defmodule Metrics do
    @moduledoc false
    use TypedEctoSchema

    @derive {Jason.Encoder,
             only: [
               :rate,
               :latest,
               :avg,
               :max,
               :buffer,
               :inserts,
               :inserts_string,
               :recent,
               :rejected,
               :fields
             ]}

    typed_embedded_schema do
      field(:rate, :integer)
      field(:latest, :integer)
      field(:avg, :integer)
      field(:max, :integer)
      field(:buffer, :integer)
      field(:inserts, :integer)
      field(:inserts_string, :string)
      field(:recent, :integer)
      field(:rejected, :integer)
      field(:fields, :integer)
    end
  end

  defmodule Notifications do
    @moduledoc false
    use TypedEctoSchema

    @primary_key false
    @derive {Jason.Encoder,
             only: [
               :team_user_ids_for_email,
               :team_user_ids_for_sms,
               :other_email_notifications,
               :user_email_notifications,
               :user_text_notifications,
               :user_schema_update_notifications,
               :team_user_ids_for_schema_updates
             ]}

    typed_embedded_schema do
      field(:team_user_ids_for_email, {:array, :string}, default: [])
      field(:team_user_ids_for_sms, {:array, :string}, default: [])
      field(:other_email_notifications, :string)
      field(:user_email_notifications, :boolean, default: false)
      field(:user_text_notifications, :boolean, default: false)
      field(:user_schema_update_notifications, :boolean, default: true)
      field(:team_user_ids_for_schema_updates, {:array, :string}, default: [])
    end

    def changeset(notifications, attrs) do
      notifications
      |> cast(attrs, [
        :team_user_ids_for_email,
        :team_user_ids_for_sms,
        :other_email_notifications,
        :user_email_notifications,
        :user_text_notifications,
        :user_schema_update_notifications,
        :team_user_ids_for_schema_updates
      ])
    end
  end

  @system_source_types [:metrics, :logs]
  @system_source_type_values [:metrics, :logs, :traces, :alerts]
  @reserved_drop_field_heads ~w(id event_message timestamp)
  # Fields that ingest metrics set themselves.
  @reserved_labels ~w(user_id source_id source_uuid backend_id system_source)

  typed_schema "sources" do
    field :name, :string
    field :description, :string, default: nil
    field :service_name, :string
    field :token, Ecto.UUID.Atom, autogenerate: true
    field :public_token, :string
    field :favorite, :boolean, default: false
    field :bigquery_table_ttl, :integer
    field :api_quota, :integer, default: @default_source_api_quota
    field :webhook_notification_url, :string
    field :slack_hook_url, :string
    field :metrics, :map, virtual: true
    field :has_rejected_events, :boolean, default: false, virtual: true
    field :bq_table_id, :string, virtual: true
    field :bq_dataset_id, :string, virtual: true
    field :bq_table_partition_type, Ecto.Enum, values: [:pseudo, :timestamp], default: :timestamp
    field :bq_storage_write_api, :boolean, default: false
    field :custom_event_message_keys, :string
    field :custom_event_message_keys_parsed, {:array, :any}, virtual: true
    field :log_events_updated_at, :naive_datetime
    field :notifications_every, :integer, default: :timer.hours(4)
    field :lock_schema, :boolean, default: false
    field :validate_schema, :boolean, default: true
    field :drop_lql_filters, Ecto.LqlRules, default: []
    field :drop_lql_string, :string
    field :default_search_lql, :string, default: nil
    field :disable_tailing, :boolean, default: false
    field :enable_spooling, :boolean, default: false
    field :suggested_keys, :string, default: ""
    field :retention_days, :integer, virtual: true
    field :transform_copy_fields, :string
    field :transform_copy_fields_parsed, {:array, :map}, virtual: true
    field :transform_key_values, :string
    field :transform_key_values_parsed, {:array, :map}, virtual: true
    field :transform_drop_fields, :string
    field :transform_drop_fields_parsed, {:array, {:array, :string}}, virtual: true
    field :bigquery_clustering_fields, :string
    field :system_source, :boolean, default: false
    field :system_source_type, OpenEnum, values: @system_source_type_values
    field :labels, :string
    field :managed_by, :string
    field :managed_by_url, :string

    field :default_ingest_backend_enabled?, :boolean,
      source: :default_ingest_backend_enabled,
      default: false

    # Causes a shitstorm
    # field :bigquery_schema, Ecto.Term

    belongs_to :user, Logflare.User

    has_many :rules, Logflare.Rules.Rule

    many_to_many :backends, Logflare.Backends.Backend,
      join_through: "sources_backends",
      on_replace: :delete

    has_many :saved_searches, Logflare.SavedSearch

    embeds_one :notifications, Notifications, on_replace: :update

    has_one :source_schema, Logflare.SourceSchemas.SourceSchema

    timestamps()
  end

  def no_casting_changeset(source) do
    source
    |> cast(%{}, [])
  end

  @doc false
  def changeset(source, attrs) do
    source
    |> cast(attrs, [
      :name,
      :description,
      :service_name,
      :public_token,
      :favorite,
      :bigquery_table_ttl,
      :bigquery_clustering_fields,
      # users can't update thier API quota currently
      :api_quota,
      :webhook_notification_url,
      :slack_hook_url,
      :custom_event_message_keys,
      :log_events_updated_at,
      :notifications_every,
      :lock_schema,
      :validate_schema,
      :drop_lql_filters,
      :drop_lql_string,
      :default_search_lql,
      :suggested_keys,
      :retention_days,
      :transform_copy_fields,
      :transform_key_values,
      :transform_drop_fields,
      :disable_tailing,
      :enable_spooling,
      :default_ingest_backend_enabled?,
      :bq_storage_write_api,
      :labels,
      :system_source,
      :system_source_type
    ])
    |> cast_embed(:notifications, with: &Notifications.changeset/2)
    |> default_validations(source)
  end

  def update_by_user_changeset(source, attrs) do
    source
    |> cast(attrs, [
      :name,
      :description,
      :service_name,
      :public_token,
      :favorite,
      :bigquery_table_ttl,
      :bigquery_clustering_fields,
      :webhook_notification_url,
      :slack_hook_url,
      :custom_event_message_keys,
      :notifications_every,
      :lock_schema,
      :validate_schema,
      :drop_lql_filters,
      :drop_lql_string,
      :default_search_lql,
      :suggested_keys,
      :retention_days,
      :transform_copy_fields,
      :transform_key_values,
      :transform_drop_fields,
      :disable_tailing,
      :enable_spooling,
      :default_ingest_backend_enabled?,
      :bq_storage_write_api,
      :labels
    ])
    |> cast_embed(:notifications, with: &Notifications.changeset/2)
    |> ManagedBy.cast_and_validate(attrs)
    |> default_validations(source)
  end

  def default_validations(changeset, source) do
    changeset
    |> normalize_description()
    |> validate_required([:name])
    |> unique_constraint(:name, name: :sources_name_index)
    |> unique_constraint(:token)
    |> unique_constraint(:public_token)
    |> put_source_ttl_change()
    |> validate_source_ttl(source)
    |> validate_drop_fields()
    |> validate_transform_rules(:transform_copy_fields, &copy_rule_error/1)
    |> validate_transform_rules(:transform_key_values, &key_value_rule_error/1)
    |> normalize_and_validate_labels()
  end

  @spec validate_transform_rules(Ecto.Changeset.t(), atom(), (String.t() -> String.t() | nil)) ::
          Ecto.Changeset.t()
  defp validate_transform_rules(changeset, field, rule_error) do
    validate_change(changeset, field, fn ^field, config ->
      errors =
        config
        |> String.split("\n")
        |> Enum.map(&String.trim/1)
        |> Enum.reject(&(&1 == ""))
        |> Enum.map(&{&1, rule_error.(&1)})
        |> Enum.reject(fn {_rule, message} -> is_nil(message) end)
        |> Enum.map(fn {rule, message} -> "#{message}: #{rule}" end)

      Enum.map(errors, &{field, &1})
    end)
  end

  @spec copy_rule_error(String.t()) :: String.t() | nil
  defp copy_rule_error(rule) do
    case String.split(rule, ":", parts: 2) do
      [from, to] -> path_pair_error(from, to, false)
      _ -> "expected from:to"
    end
  end

  @spec key_value_rule_error(String.t()) :: String.t() | nil
  defp key_value_rule_error(rule) do
    case String.split(rule, ":", parts: 3) do
      [from, to] -> path_pair_error(from, to, true)
      [from, to, accessor] -> accessor_error(accessor) || path_pair_error(from, to, true)
      _ -> "expected key:destination or key:destination:accessor"
    end
  end

  @spec accessor_error(String.t()) :: String.t() | nil
  defp accessor_error(accessor) do
    if String.trim(accessor) == "", do: "accessor cannot be empty"
  end

  @spec path_pair_error(String.t(), String.t(), boolean()) :: String.t() | nil
  defp path_pair_error(from, to, reject_nested?) do
    from_path = rule_path(from)
    to_path = rule_path(to)

    cond do
      not valid_rule_path?(from_path) or not valid_rule_path?(to_path) ->
        "paths cannot be empty or contain empty segments"

      from_path == to_path ->
        "source and destination are the same field"

      reject_nested? and List.starts_with?(to_path, from_path) ->
        "destination cannot be nested under the lookup field"

      true ->
        nil
    end
  end

  @spec rule_path(String.t()) :: [String.t()]
  defp rule_path(path) do
    path
    |> String.replace_prefix("m.", "metadata.")
    |> String.split(".")
  end

  @spec valid_rule_path?([String.t()]) :: boolean()
  defp valid_rule_path?(path), do: Enum.all?(path, &(&1 != ""))

  defp validate_drop_fields(changeset) do
    validate_change(changeset, :transform_drop_fields, fn :transform_drop_fields, config ->
      reserved = reserved_drop_field_heads(config)

      case reserved do
        [] ->
          []

        fields ->
          [
            transform_drop_fields: "cannot drop reserved fields: #{Enum.join(fields, ", ")}"
          ]
      end
    end)
  end

  defp reserved_drop_field_heads(config) when is_non_empty_binary(config) do
    config
    |> String.split("\n", trim: true)
    |> Enum.flat_map(fn raw ->
      raw
      |> String.trim()
      |> String.replace_prefix("m.", "metadata.")
      |> String.split(".", parts: 2)
      |> case do
        [head | _] when head in @reserved_drop_field_heads -> [head]
        _ -> []
      end
    end)
    |> Enum.uniq()
  end

  defp reserved_drop_field_heads(_config), do: []

  defp put_source_ttl_change(changeset) do
    value = get_field(changeset, :retention_days)
    put_change(changeset, :bigquery_table_ttl, value)
  end

  def validate_source_ttl(changeset, source) do
    if source.user_id do
      user = Users.get(source.user_id)
      plan = Billing.get_plan_by_user(user)

      validate_change(changeset, :retention_days, fn :retention_days, ttl ->
        days = round(plan.limit_source_ttl / :timer.hours(24))

        cond do
          user.bigquery_project_id != GCPConfig.default_project_id() ->
            []

          ttl > days ->
            [retention_days: "ttl is over your plan limit"]

          true ->
            []
        end
      end)
    else
      changeset
    end
  end

  defp normalize_and_validate_labels(%_{changes: changes} = changeset)
       when not is_map_key(changes, :labels), do: changeset

  defp normalize_and_validate_labels(changeset) do
    {normalized, errors} =
      case get_change(changeset, :labels) do
        value when value in [nil, ""] ->
          {[], []}

        labels ->
          get_normalized_and_errors(labels)
      end

    errors
    |> Enum.uniq()
    |> Enum.reduce(changeset, fn {k, v}, cs -> add_error(cs, k, v) end)
    |> then(fn
      changeset when normalized == [] ->
        put_change(changeset, :labels, "")

      changeset ->
        changeset
        |> put_change(:labels, normalized |> Enum.reverse() |> Enum.join(","))
    end)
  end

  defp normalize_description(changeset) do
    update_change(changeset, :description, fn
      description when is_binary(description) ->
        String.trim(description)

      value ->
        value
    end)
  end

  defp reserved_label_errors(name) when name in @reserved_labels,
    do: [{:labels, "#{name} is a reserved label name"}]

  defp reserved_label_errors(_name), do: []

  defp get_normalized_and_errors(labels) do
    labels
    |> String.split(",", trim: true)
    |> Enum.reduce({[], []}, fn pair, {normalized, errors} ->
      case pair |> String.trim() |> String.split("=") do
        [k, v] when k != "" and v != "" ->
          name = String.trim(k)
          {["#{name}=#{String.trim(v)}" | normalized], reserved_label_errors(name) ++ errors}

        [_, ""] ->
          {normalized, [{:labels, "each label must have a non-empty value"} | errors]}

        ["", _] ->
          {normalized, [{:labels, "each label must have a non-empty key"} | errors]}

        [_] ->
          {normalized, [{:labels, "each label must be in key=value format"} | errors]}

        _ ->
          {normalized, [{:labels, "each label must have exactly one '=' sign"} | errors]}
      end
    end)
  end

  def generate_bq_table_id(%__MODULE__{} = source) do
    bq_project_id = source.user.bigquery_project_id || GCPConfig.default_project_id()

    table = format_table_name(source.token)

    dataset_id =
      source.user.bigquery_dataset_id || "#{source.user.id}" <> GCPConfig.dataset_id_append()

    "`#{BigQueryAdaptor.escape_bq_identifier(bq_project_id)}`.`#{BigQueryAdaptor.escape_bq_identifier(dataset_id)}`.`#{BigQueryAdaptor.escape_bq_identifier(table)}`"
  end

  @spec format_table_name(atom) :: String.t()
  def format_table_name(source_token) when is_atom(source_token) do
    source_token
    |> Atom.to_string()
    |> String.replace("-", "_")
  end

  @type custom_event_message_key ::
          :id | :message | {:query, {:ok, Warpath.Expression.t()} | {:error, term()}}

  @spec parse_custom_event_message_keys(%__MODULE__{}) :: %__MODULE__{}
  def parse_custom_event_message_keys(%__MODULE__{custom_event_message_keys: keys} = source)
      when is_binary(keys) do
    parsed =
      keys
      |> String.split(",", trim: true)
      |> Enum.map(&parse_custom_event_message_key/1)

    %{source | custom_event_message_keys_parsed: parsed}
  end

  def parse_custom_event_message_keys(%__MODULE__{} = source) do
    %{source | custom_event_message_keys_parsed: nil}
  end

  @spec parse_custom_event_message_key(String.t()) :: custom_event_message_key()
  defp parse_custom_event_message_key(key) do
    case String.trim(key) do
      "id" -> :id
      "message" -> :message
      "event_message" -> :message
      "m." <> rest -> {:query, Warpath.Expression.compile("$.metadata.#{rest}")}
      path -> {:query, Warpath.Expression.compile("$.#{path}")}
    end
  end

  @spec parse_key_values_config(%__MODULE__{}) :: %__MODULE__{}
  def parse_key_values_config(%__MODULE__{transform_key_values: nil} = source) do
    %{source | transform_key_values_parsed: nil}
  end

  def parse_key_values_config(%__MODULE__{transform_key_values: config} = source) do
    parsed =
      config
      |> String.split(~r/\n/, trim: true)
      |> Enum.flat_map(fn instruction ->
        instruction = String.trim(instruction)

        case String.split(instruction, ":", parts: 3) do
          [lookup_key, dest_key, accessor_path] ->
            lookup_key = String.replace_prefix(lookup_key, "m.", "metadata.")
            dest_key = String.replace_prefix(dest_key, "m.", "metadata.")

            [
              %{
                from_path: String.split(lookup_key, "."),
                to_path: String.split(dest_key, "."),
                accessor_path: String.trim(accessor_path)
              }
            ]

          [lookup_key, dest_key] ->
            lookup_key = String.replace_prefix(lookup_key, "m.", "metadata.")
            dest_key = String.replace_prefix(dest_key, "m.", "metadata.")

            [
              %{
                from_path: String.split(lookup_key, "."),
                to_path: String.split(dest_key, "."),
                accessor_path: nil
              }
            ]

          _ ->
            []
        end
      end)

    %{source | transform_key_values_parsed: parsed}
  end

  @spec parse_copy_fields_config(%__MODULE__{}) :: %__MODULE__{}
  def parse_copy_fields_config(%__MODULE__{transform_copy_fields: config} = source)
      when is_non_empty_binary(config) do
    parsed =
      config
      |> String.split("\n", trim: true)
      |> Enum.flat_map(fn raw ->
        instruction = String.trim(raw)

        case String.split(instruction, ":", parts: 2) do
          [from, to] ->
            from = String.replace_prefix(from, "m.", "metadata.")
            to = String.replace_prefix(to, "m.", "metadata.")
            [%{from_path: String.split(from, "."), to_path: String.split(to, ".")}]

          _ ->
            []
        end
      end)

    %{source | transform_copy_fields_parsed: parsed}
  end

  def parse_copy_fields_config(%__MODULE__{} = source) do
    %{source | transform_copy_fields_parsed: nil}
  end

  @spec parse_drop_fields_config(%__MODULE__{}) :: %__MODULE__{}
  def parse_drop_fields_config(%__MODULE__{transform_drop_fields: config} = source)
      when is_non_empty_binary(config) do
    parsed =
      config
      |> String.split("\n", trim: true)
      |> Enum.flat_map(&parse_drop_fields_line/1)

    %{source | transform_drop_fields_parsed: parsed}
  end

  def parse_drop_fields_config(%__MODULE__{} = source) do
    %{source | transform_drop_fields_parsed: nil}
  end

  defp parse_drop_fields_line(raw) do
    case String.trim(raw) do
      "" -> []
      path -> drop_fields_segments(path)
    end
  end

  defp drop_fields_segments(path) do
    case path |> String.replace_prefix("m.", "metadata.") |> String.split(".") do
      [head | _] when head in @reserved_drop_field_heads -> []
      segments -> [segments]
    end
  end

  def system_source_types, do: @system_source_types

  @doc """
  Returns a combined list of BigQuery clustering fields
  and suggested keys to be used for query optimization.

  ## Examples

      iex> source = %Source{bigquery_clustering_fields: "id,timestamp", suggested_keys: "m.user_id,status"}
      iex> recommended_query_fields(source)
      ["id", "timestamp", "m.user_id", "status"]


    with trailing `!` for `:suggested_keys`:

      iex> source = %Source{bigquery_clustering_fields: "id,timestamp", suggested_keys: "m.user_id!,status"}
      iex> recommended_query_fields(source)
      ["id", "timestamp", "m.user_id!", "status"]


      iex> source = %Source{bigquery_clustering_fields: nil, suggested_keys: ""}
      iex> recommended_query_fields(source)
      []
  """
  @spec recommended_query_fields(%__MODULE__{}) :: [String.t()]
  def recommended_query_fields(%__MODULE__{} = source) do
    clustering_fields =
      (source.bigquery_clustering_fields || "")
      |> String.split(",", trim: true)

    suggested_keys =
      (source.suggested_keys || "")
      |> String.split(",", trim: true)
      |> Enum.map(&String.trim/1)

    clustering_fields ++ suggested_keys
  end

  @spec required_query_field?(String.t()) :: boolean()
  def required_query_field?(field) when is_binary(field) do
    field
    |> String.trim()
    |> String.ends_with?("!")
  end

  @spec query_field_name(String.t()) :: String.t()
  def query_field_name(field) when is_binary(field) do
    field
    |> String.trim()
    |> String.trim_trailing("!")
  end
end
