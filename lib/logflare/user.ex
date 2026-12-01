defmodule Logflare.User do
  @moduledoc """
  User schema and changeset
  """
  use TypedEctoSchema

  import Ecto.Changeset

  alias Logflare.Alerting.AlertQuery
  alias Logflare.Backends.Adaptor.BigQueryAdaptor
  alias Logflare.Billing.BillingAccount
  alias Logflare.Google.BigQuery
  alias Logflare.Google.BigQuery.AccessCheck
  alias Logflare.Google.BigQuery.GCPConfig
  alias Logflare.Partners.Partner
  alias Logflare.Sources.Source
  alias Logflare.Teams.Team
  alias Logflare.Users.UserPreferences
  alias Logflare.Vercel

  @type id :: pos_integer()

  @derive {Jason.Encoder,
           only: [
             :email,
             :provider,
             :api_key,
             :email_preferred,
             :name,
             :image,
             :email_me_product,
             :phone,
             :bigquery_project_id,
             :bigquery_dataset_location,
             :bigquery_dataset_id,
             :bigquery_reservation_alerts,
             :bigquery_reservation_search,
             :bigquery_additional_projects,
             :api_quota,
             :company,
             :token,
             :metadata,
             :partner_upgraded,
             :system_monitoring
           ]}

  @default_user_api_quota 150

  @default_dataset_location "US"
  @valid_bq_dataset_locations [
    "US",
    "EU",
    "us-west2",
    "northamerica-northeast1",
    "us-east4",
    "southamerica-east1",
    "europe-north1",
    "europe-west2",
    "europe-west6",
    "asia-east2",
    "asia-south1",
    "asia-northeast2",
    "asia-east1",
    "asia-northeast1",
    "asia-southeast1",
    "australia-southeast1"
  ]

  typed_schema "users" do
    field :email, :string
    field :provider, :string
    # TODO: change type to Ecto.UUID and autogenerate
    field :token, :string
    field :api_key, :string
    field :old_api_key, :string
    field :email_preferred, :string
    field :name, :string
    field :image, :string
    field :email_me_product, :boolean, default: false
    field :admin, :boolean, default: false
    field :phone, :string
    field :bigquery_project_id, :string
    field :bigquery_dataset_location, :string
    field :bigquery_dataset_id, :string
    field :bigquery_reservation_search, :string
    field :bigquery_reservation_alerts, :string
    field :bigquery_processed_bytes_limit, :integer
    field :bigquery_enable_managed_service_accounts, :boolean, default: false
    field :bigquery_additional_projects, :string
    field :bigquery_manage_access, :boolean, default: true
    field :bigquery_managed_service_accounts, {:array, :string}, default: []
    field :api_quota, :integer, default: @default_user_api_quota
    field :valid_google_account, :boolean
    field :provider_uid, :string
    field :company, :string
    field :billing_enabled, :boolean, default: true
    field :endpoints_beta, :boolean, default: false
    field :metadata, :map
    embeds_one :preferences, UserPreferences
    field :partner_upgraded, :boolean, default: false
    field :system_monitoring, :boolean, default: false

    has_many :sources, Source
    has_many :endpoint_queries, Logflare.Endpoints.EndpointQuery
    has_many :alert_queries, AlertQuery
    has_many :backends, Logflare.Backends.Backend
    has_many :vercel_auths, Vercel.Auth

    has_one :team, Team
    belongs_to :partner, Partner
    has_one :billing_account, BillingAccount

    timestamps()
  end

  @user_allowed_fields [
    :email,
    :provider,
    :email_preferred,
    :name,
    :image,
    :email_me_product,
    :phone,
    :bigquery_project_id,
    :bigquery_dataset_location,
    :bigquery_dataset_id,
    :bigquery_reservation_alerts,
    :bigquery_reservation_search,
    :bigquery_processed_bytes_limit,
    :bigquery_enable_managed_service_accounts,
    :bigquery_additional_projects,
    :bigquery_manage_access,
    :bigquery_managed_service_accounts,
    :valid_google_account,
    :provider_uid,
    :company,
    :partner_upgraded,
    :system_monitoring
  ]

  @fields @user_allowed_fields ++
            [
              :metadata,
              :token,
              :api_key,
              :old_api_key,
              :api_quota,
              :billing_enabled,
              :endpoints_beta,
              :partner_id
            ]

  @doc """
  Users are not allowed to modify :token, :admin, :api_quota, :api_key and others
  """
  def user_allowed_changeset(user, attrs) do
    user
    |> hide_bigquery_defaults()
    |> cast(attrs, @user_allowed_fields)
    |> cast_assoc(:team)
    |> default_validations(user)
  end

  @doc false
  def changeset(user, attrs) do
    user
    |> cast(attrs, @fields)
    |> add_api_key()
    |> add_token()
    |> add_provider_uid()
    |> cast_assoc(:team)
    |> default_validations(user)
  end

  defp add_token(%{data: %{token: nil}, changes: changes} = changeset)
       when not is_map_key(changes, :token) do
    put_change(changeset, :token, Ecto.UUID.generate())
  end

  defp add_token(changeset), do: changeset

  defp add_provider_uid(%{data: %{provider_uid: nil}, changes: changes} = changeset)
       when not is_map_key(changes, :provider_uid) do
    put_change(changeset, :provider_uid, Ecto.UUID.generate())
  end

  defp add_provider_uid(changeset), do: changeset

  defp add_api_key(%{data: %{api_key: nil}, changes: changes} = changeset)
       when not is_map_key(changes, :api_key) do
    api_key =
      :crypto.strong_rand_bytes(12)
      |> Base.url_encode64()
      |> binary_part(0, 12)

    put_change(changeset, :api_key, api_key)
  end

  defp add_api_key(changeset), do: changeset

  def default_validations(changeset, user) do
    changeset
    |> validate_required([:email, :provider, :token, :provider_uid, :api_key])
    |> update_change(:email, &String.downcase/1)
    |> update_change(:email_preferred, fn
      nil -> nil
      x when is_binary(x) -> String.downcase(x)
    end)
    |> downcase_email_provider_uid(user)
    |> unique_constraint(:email, name: :users_lower_email_index)
    |> validate_bq_dataset_location()
    |> validate_bq_dataset_id()
    |> validate_bigquery_manage_access()
    |> validate_gcp_project(:bigquery_project_id, user_id: user.id)
  end

  @doc """
  Returns true when the user stores data in their own BigQuery project (BYOB).
  """
  @spec byob?(t()) :: boolean()
  def byob?(%__MODULE__{bigquery_project_id: project_id}), do: byob_project_id?(project_id)

  @doc """
  Validates the BYOB access opt-out and the selection of managed service accounts.

  An account can turn on the opt-out only together with its own BigQuery project. A stored
  opt-out stays when the project is removed, so that it applies again when the account connects
  a project. When Logflare manages access, the selection resets. When a BYOB account opts out,
  the selection replaces `bigquery_enable_managed_service_accounts`, so that field turns off.
  When an opted-out BYOB account changes the opt-out, the selection, the project, or the
  dataset, `Logflare.Google.BigQuery.AccessCheck` must pass.
  """
  @spec validate_bigquery_manage_access(Ecto.Changeset.t()) :: Ecto.Changeset.t()
  def validate_bigquery_manage_access(changeset) do
    changeset
    |> validate_required([:bigquery_manage_access, :bigquery_managed_service_accounts])
    |> update_change(:bigquery_managed_service_accounts, &normalize_managed_service_accounts/1)
    |> apply_bigquery_manage_access()
    |> validate_subset(
      :bigquery_managed_service_accounts,
      BigQueryAdaptor.managed_service_account_emails(),
      message: "must be managed service accounts in the Logflare pool"
    )
    |> validate_bigquery_dataset_access()
  end

  defp normalize_managed_service_accounts(nil), do: nil

  defp normalize_managed_service_accounts(emails) do
    emails
    |> Enum.reject(&(&1 == ""))
    |> Enum.uniq()
  end

  defp apply_bigquery_manage_access(changeset) do
    cond do
      get_field(changeset, :bigquery_manage_access) ->
        put_change(changeset, :bigquery_managed_service_accounts, [])

      byob_project_id?(get_field(changeset, :bigquery_project_id)) ->
        put_change(changeset, :bigquery_enable_managed_service_accounts, false)

      changed?(changeset, :bigquery_manage_access) ->
        add_error(
          changeset,
          :bigquery_manage_access,
          "can be turned off only for your own BigQuery project"
        )

      true ->
        changeset
    end
  end

  defp validate_bigquery_dataset_access(%Ecto.Changeset{valid?: true} = changeset) do
    opted_out? =
      get_field(changeset, :bigquery_manage_access) == false and
        byob_project_id?(get_field(changeset, :bigquery_project_id))

    access_changed? =
      Enum.any?(
        [
          :bigquery_manage_access,
          :bigquery_managed_service_accounts,
          :bigquery_project_id,
          :bigquery_dataset_id
        ],
        &changed?(changeset, &1)
      )

    if opted_out? and access_changed? do
      changeset
      |> apply_changes()
      |> AccessCheck.check()
      |> case do
        :ok ->
          changeset

        {:error, error} ->
          add_error(changeset, :bigquery_manage_access, AccessCheck.format_error(error),
            access_check: error
          )
      end
    else
      changeset
    end
  end

  defp validate_bigquery_dataset_access(changeset), do: changeset

  defp byob_project_id?(project_id) when is_binary(project_id), do: project_id != bq_project_id()
  defp byob_project_id?(_project_id), do: false

  @spec parse_bigquery_additional_projects(t()) :: [String.t()]
  def parse_bigquery_additional_projects(%__MODULE__{bigquery_additional_projects: nil}), do: []

  def parse_bigquery_additional_projects(%__MODULE__{bigquery_additional_projects: projects}) do
    projects
    |> String.split(",")
    |> Enum.map(&String.trim/1)
    |> Enum.reject(&(&1 == ""))
  end

  def hide_bigquery_defaults(user) do
    if user.bigquery_project_id == bq_project_id() do
      %{
        user
        | bigquery_project_id: nil,
          bigquery_dataset_id: nil,
          bigquery_dataset_location: nil,
          bigquery_processed_bytes_limit: nil,
          bigquery_reservation_alerts: nil,
          bigquery_reservation_search: nil,
          bigquery_additional_projects: nil
      }
    else
      user
    end
  end

  def downcase_email_provider_uid(changeset, user) do
    if user.provider == "email" do
      changeset
      |> update_change(:provider_uid, &String.downcase/1)
    else
      changeset
    end
  end

  @doc """
  Creates the BigQuery dataset when the project changes. Adds an error to `field` when the create
  fails.

  Run it as the last validation. It makes no API call when the changeset is already invalid, so a
  refused save does not create a dataset.
  """
  @spec validate_gcp_project(Ecto.Changeset.t(), atom(), keyword()) :: Ecto.Changeset.t()
  def validate_gcp_project(changeset, field, options \\ [])

  def validate_gcp_project(%Ecto.Changeset{valid?: false} = changeset, _field, _options),
    do: changeset

  def validate_gcp_project(changeset, field, options) do
    validate_change(changeset, field, fn _, bigquery_project_id ->
      dataset_id =
        changeset.changes[:bigquery_dataset_id] ||
          "#{options[:user_id]}" <> GCPConfig.dataset_id_append()

      location = changeset.changes[:bigquery_dataset_location] || @default_dataset_location

      project_id = bigquery_project_id || bq_project_id()

      case BigQuery.create_dataset(
             options[:user_id],
             dataset_id,
             location,
             project_id,
             manage_access: get_field(changeset, :bigquery_manage_access)
           ) do
        {:ok, _} ->
          []

        {:error, %Tesla.Env{status: 409}} ->
          []

        {:error, message} ->
          error_message = BigQuery.GenUtils.get_tesla_error_message(message)
          [{field, options[:message] || "#{error_message}"}]
      end
    end)
  end

  @spec validate_bq_dataset_id(Ecto.Changeset.t()) :: Ecto.Changeset.t()
  def validate_bq_dataset_id(changeset) do
    validate_format(changeset, :bigquery_dataset_id, BigQueryAdaptor.bq_identifier_pattern(),
      message: "must contain only letters, numbers, and underscores"
    )
  end

  def validate_bq_dataset_location(changeset) do
    field = :bigquery_dataset_location

    validate_change(changeset, field, fn _, bq_dataset_loc ->
      if bq_dataset_loc in valid_bq_dataset_locations() do
        []
      else
        [{field, "Invalid BigQuery dataset location."}]
      end
    end)
  end

  def valid_bq_dataset_locations do
    @valid_bq_dataset_locations
  end

  def bq_project_id do
    GCPConfig.default_project_id()
  end

  def generate_bq_dataset_id(%__MODULE__{id: id}), do: generate_bq_dataset_id(id)

  def generate_bq_dataset_id(id) do
    "#{id}" <> GCPConfig.dataset_id_append()
  end
end
