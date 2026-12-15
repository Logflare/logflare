defmodule Logflare.Alerting.AlertQuery do
  @moduledoc false
  use TypedEctoSchema

  import Ecto.Changeset

  alias Crontab.CronExpression.Parser, as: CronParser
  alias Crontab.Scheduler
  alias Logflare.Backends
  alias Logflare.Endpoints.EndpointQuery
  alias Logflare.ManagedBy

  @identifier ~r/\A[A-Za-z_][A-Za-z0-9_]*\z/

  @derive {Jason.Encoder,
           only: [
             :id,
             :token,
             :cron,
             :name,
             :description,
             :language,
             :query,
             :webhook_notification_url,
             :slack_hook_url,
             :enabled,
             :backends,
             :managed_by,
             :managed_by_url
           ]}
  typed_schema "alert_queries" do
    field :name, :string
    field :description, :string
    field :language, Ecto.Enum, values: [:bq_sql, :ch_sql, :pg_sql, :lql], default: :bq_sql
    field :query, :string
    field :cron, :string
    field :source_mapping, :map
    field :token, Ecto.UUID, autogenerate: true
    field :slack_hook_url, :string
    field :webhook_notification_url, :string
    field :enabled, :boolean, default: true
    field :managed_by, :string
    field :managed_by_url, :string
    field :rule_key, :string
    field :group_by_keys, {:array, :string}, default: []
    field :severity, Ecto.Enum, values: [:info, :warning, :critical]
    field :category, :string
    field :title_column, :string
    field :description_column, :string

    belongs_to :user, Logflare.User
    belongs_to :check_backend, Logflare.Backends.Backend

    many_to_many :backends, Logflare.Backends.Backend,
      join_through: "alert_queries_backends",
      on_replace: :delete

    timestamps()
  end

  @doc false
  def changeset(alert_query, attrs) do
    alert_query
    |> cast(attrs, [
      :name,
      :description,
      :language,
      :query,
      :cron,
      :slack_hook_url,
      :webhook_notification_url,
      :enabled,
      :rule_key,
      :group_by_keys,
      :severity,
      :category,
      :title_column,
      :description_column,
      :check_backend_id
    ])
    |> ManagedBy.cast_and_validate(attrs)
    |> validate_required([:name, :query, :cron, :language])
    |> validate_format(:rule_key, ~r/\A[A-Za-z0-9_.:-]+\z/)
    |> validate_rule_language()
    |> validate_check_backend()
    |> validate_format(:title_column, @identifier)
    |> validate_format(:description_column, @identifier)
    |> validate_change(:group_by_keys, fn :group_by_keys, keys ->
      if Enum.all?(keys, &Regex.match?(@identifier, &1)),
        do: [],
        else: [group_by_keys: "must be column names"]
    end)
    |> validate_change(:cron, fn :cron, cron ->
      with {:ok, expr} <- CronParser.parse(cron),
           [first, second] <- Scheduler.get_next_run_dates(expr) |> Enum.take(2),
           true <- NaiveDateTime.diff(first, second, :minute) <= -5 do
        []
      else
        [] -> [cron: "not enough run dates"]
        false -> [cron: "can only trigger up to 5 minute intervals"]
        {:error, msg} -> [cron: msg]
      end
    end)

    # this source mapping logic is for any generic changeset
    # we implement the same columns for now,
    # can consider migrating to separate table in future.
    |> EndpointQuery.update_source_mapping()
  end

  defp validate_rule_language(changeset) do
    case {get_field(changeset, :rule_key), get_field(changeset, :language)} do
      {rule_key, :lql} when is_binary(rule_key) ->
        add_error(changeset, :language, "must be SQL for issue rules")

      {nil, :ch_sql} ->
        add_error(changeset, :language, "must have a rule_key for ch_sql")

      _ ->
        changeset
    end
  end

  defp validate_check_backend(changeset) do
    user_id = get_field(changeset, :user_id)

    validate_change(changeset, :check_backend_id, fn :check_backend_id, id ->
      case Backends.fetch_backend_by(id: id, user_id: user_id) do
        {:ok, _backend} -> []
        {:error, :not_found} -> [check_backend_id: "not found"]
      end
    end)
  end
end
