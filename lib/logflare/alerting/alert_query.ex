defmodule Logflare.Alerting.AlertQuery do
  @moduledoc false
  use TypedEctoSchema

  import Ecto.Changeset

  alias Crontab.CronExpression.Parser, as: CronParser
  alias Crontab.Scheduler
  alias Logflare.Endpoints.EndpointQuery
  alias Logflare.ManagedBy

  @derive {Jason.Encoder,
           only: [
             :id,
             :token,
             :cron,
             :name,
             :description,
             :language,
             :query,
             :fingerprint_keys,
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
    field :language, Ecto.Enum, values: [:bq_sql, :pg_sql, :lql], default: :bq_sql
    field :query, :string
    field :fingerprint_keys, :string
    field :cron, :string
    field :source_mapping, :map
    field :token, Ecto.UUID, autogenerate: true
    field :slack_hook_url, :string
    field :webhook_notification_url, :string
    field :enabled, :boolean, default: true
    field :managed_by, :string
    field :managed_by_url, :string

    belongs_to :user, Logflare.User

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
      :fingerprint_keys,
      :cron,
      :slack_hook_url,
      :webhook_notification_url,
      :enabled
    ])
    |> ManagedBy.cast_and_validate(attrs)
    |> validate_required([:name, :query, :cron, :language])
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
end
