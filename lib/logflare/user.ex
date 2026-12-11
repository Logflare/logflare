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
  alias Logflare.Google.BigQuery.GCPConfig
  alias Logflare.ManagedBy
  alias Logflare.Partners.Partner
  alias Logflare.SingleTenant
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
             :bigquery_processed_bytes_limit,
             :bigquery_enable_managed_service_accounts,
             :bigquery_additional_projects,
             :api_quota,
             :company,
             :token,
             :metadata,
             :partner_upgraded,
             :system_monitoring,
             :managed_by,
             :managed_by_url
           ]}

  @default_user_api_quota 150

  @default_dataset_location "US"
  @default_processed_bytes_limit 10_000_000_000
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
    field :managed_by, :string
    field :managed_by_url, :string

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
    :company,
    :system_monitoring
  ]

  @internal_fields [:email, :provider, :provider_uid, :valid_google_account, :partner_upgraded]

  @personal_fields [:phone, :company]

  @account_settings_fields [
    :name,
    :email_preferred,
    :email_me_product,
    :system_monitoring,
    :bigquery_project_id,
    :bigquery_dataset_location,
    :bigquery_dataset_id,
    :bigquery_reservation_alerts,
    :bigquery_reservation_search,
    :bigquery_processed_bytes_limit,
    :bigquery_enable_managed_service_accounts,
    :bigquery_additional_projects
  ]

  @boolean_settings_fields [
    :email_me_product,
    :system_monitoring,
    :bigquery_enable_managed_service_accounts
  ]

  @bigquery_settings_fields Enum.filter(
                              @account_settings_fields,
                              &String.starts_with?(Atom.to_string(&1), "bigquery_")
                            )

  @fields @user_allowed_fields ++
            @internal_fields ++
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
  Changeset for the web UI account form. It cannot change the sign-in identity (`email`,
  `provider`, `provider_uid`, `valid_google_account`), `partner_upgraded`, `token`, `admin`,
  `api_quota`, `api_key` and others. Internal paths use `changeset/2`.
  """
  @spec user_allowed_changeset(t(), map()) :: Ecto.Changeset.t()
  def user_allowed_changeset(user, attrs) do
    user
    |> hide_bigquery_defaults()
    |> cast(attrs, @user_allowed_fields)
    |> cast_assoc(:team)
    |> default_validations(user)
  end

  @doc """
  Returns the account settings that an IaC tool can manage through `PUT /api/account`.

  While the account is managed, the web UI cannot change these settings or the team name.
  """
  @spec account_settings_fields() :: [atom()]
  def account_settings_fields, do: @account_settings_fields

  @doc """
  Changeset for `PUT /api/account`. It casts the account settings, `managed_by` and
  `managed_by_url`, with the same validations as the web UI.
  """
  @spec api_changeset(t(), map()) :: Ecto.Changeset.t()
  def api_changeset(user, attrs) do
    user
    |> cast_api_settings(attrs)
    |> validate_not_null(@boolean_settings_fields)
    |> cast_assoc(:team, with: &Team.changeset/2)
    |> ManagedBy.cast_and_validate(attrs)
    |> default_validations(user)
  end

  @doc """
  Returns the BigQuery settings that `api_changeset/2` changes for these params. It does not
  run the validations, so it does not create a dataset.
  """
  @spec changed_bigquery_fields(t(), map()) :: [atom()]
  def changed_bigquery_fields(%__MODULE__{} = user, attrs) do
    user
    |> cast_api_settings(attrs)
    |> Map.fetch!(:changes)
    |> Map.keys()
    |> Enum.filter(&(&1 in @bigquery_settings_fields))
  end

  @spec cast_api_settings(t(), map()) :: Ecto.Changeset.t()
  defp cast_api_settings(user, attrs) do
    user
    |> hide_bigquery_defaults()
    |> cast(attrs, @account_settings_fields)
    |> reset_null_to_default(:bigquery_processed_bytes_limit, @default_processed_bytes_limit)
    |> hide_default_project_change()
    |> hide_default_dataset_change(user)
  end

  @spec reset_null_to_default(Ecto.Changeset.t(), atom(), term()) :: Ecto.Changeset.t()
  defp reset_null_to_default(changeset, field, default) do
    case fetch_change(changeset, field) do
      {:ok, nil} -> put_change(changeset, field, default)
      _other -> changeset
    end
  end

  @spec hide_default_project_change(Ecto.Changeset.t()) :: Ecto.Changeset.t()
  defp hide_default_project_change(changeset) do
    default_project_id = bq_project_id()

    case fetch_change(changeset, :bigquery_project_id) do
      {:ok, ^default_project_id} -> put_change(changeset, :bigquery_project_id, nil)
      _other -> changeset
    end
  end

  @spec hide_default_dataset_change(Ecto.Changeset.t(), t()) :: Ecto.Changeset.t()
  defp hide_default_dataset_change(changeset, user) do
    default_dataset_id = generate_bq_dataset_id(user)

    case {fetch_change(changeset, :bigquery_dataset_id),
          get_field(changeset, :bigquery_project_id)} do
      {{:ok, ^default_dataset_id}, nil} -> put_change(changeset, :bigquery_dataset_id, nil)
      _other -> changeset
    end
  end

  @spec validate_not_null(Ecto.Changeset.t(), [atom()]) :: Ecto.Changeset.t()
  defp validate_not_null(changeset, fields) do
    Enum.reduce(fields, changeset, fn field, acc ->
      case fetch_change(acc, field) do
        {:ok, nil} -> add_error(acc, field, "can't be null")
        _other -> acc
      end
    end)
  end

  @doc """
  Returns `true` when the web UI params change any field other than `phone` and `company`,
  or the team name.

  The user must have its team preloaded.
  """
  @spec changes_account_settings?(t(), map()) :: boolean()
  def changes_account_settings?(%__MODULE__{} = user, params) when is_map(params) do
    changeset =
      user
      |> hide_bigquery_defaults()
      |> cast(params, @user_allowed_fields -- @personal_fields)

    changeset.changes != %{} or changeset.errors != [] or changes_team_name?(user.team, params)
  end

  @spec changes_team_name?(Team.t() | nil, map()) :: boolean()
  defp changes_team_name?(%Team{name: name}, %{"team" => %{"name" => name}}), do: false
  defp changes_team_name?(_team, %{"team" => _team_params}), do: true
  defp changes_team_name?(_team, _params), do: false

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
    |> validate_own_gcp_project()
    |> validate_gcp_project(:bigquery_project_id, user_id: user.id)
  end

  @spec validate_own_gcp_project(Ecto.Changeset.t()) :: Ecto.Changeset.t()
  defp validate_own_gcp_project(changeset) do
    if SingleTenant.single_tenant?() do
      changeset
    else
      validate_exclusion(changeset, :bigquery_project_id, [bq_project_id()],
        message: "must be a Google Cloud project you own"
      )
    end
  end

  @spec parse_bigquery_additional_projects(t()) :: [String.t()]
  def parse_bigquery_additional_projects(%__MODULE__{bigquery_additional_projects: nil}), do: []

  def parse_bigquery_additional_projects(%__MODULE__{bigquery_additional_projects: projects}) do
    projects
    |> String.split(",")
    |> Enum.map(&String.trim/1)
    |> Enum.reject(&(&1 == ""))
  end

  @doc """
  Shows `nil` for the BigQuery settings that hold the Logflare defaults, when the account uses
  the default project. Values that the user set, such as `bigquery_additional_projects`, stay.
  """
  @spec hide_bigquery_defaults(t()) :: t()
  def hide_bigquery_defaults(user) do
    case user.bigquery_project_id == bq_project_id() do
      true ->
        %{
          user
          | bigquery_project_id: nil,
            bigquery_dataset_id:
              hide_default(user.bigquery_dataset_id, generate_bq_dataset_id(user)),
            bigquery_dataset_location:
              hide_default(user.bigquery_dataset_location, @default_dataset_location),
            bigquery_processed_bytes_limit:
              hide_default(user.bigquery_processed_bytes_limit, @default_processed_bytes_limit)
        }

      false ->
        user
    end
  end

  @spec hide_default(term(), term()) :: term()
  defp hide_default(default, default), do: nil
  defp hide_default(value, _default), do: value

  def downcase_email_provider_uid(changeset, user) do
    if user.provider == "email" do
      changeset
      |> update_change(:provider_uid, &String.downcase/1)
    else
      changeset
    end
  end

  def validate_gcp_project(changeset, field, options \\ [])

  def validate_gcp_project(%Ecto.Changeset{valid?: false} = changeset, _field, _options),
    do: changeset

  def validate_gcp_project(changeset, field, options) do
    validate_change(changeset, field, fn _, bigquery_project_id ->
      dataset_id =
        get_field(changeset, :bigquery_dataset_id) ||
          "#{options[:user_id]}" <> GCPConfig.dataset_id_append()

      location = get_field(changeset, :bigquery_dataset_location) || @default_dataset_location

      project_id = bigquery_project_id || bq_project_id()

      case BigQuery.create_dataset(
             options[:user_id],
             dataset_id,
             location,
             project_id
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
