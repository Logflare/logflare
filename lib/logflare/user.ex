defmodule Logflare.User do
  @moduledoc """
  User schema and changeset
  """
  use TypedEctoSchema

  import Ecto.Changeset
  import Logflare.Utils.Guards, only: [is_non_empty_binary: 1]

  alias Logflare.Alerting.AlertQuery
  alias Logflare.Backends.Adaptor.BigQueryAdaptor
  alias Logflare.Billing.BillingAccount
  alias Logflare.Google.BigQuery
  alias Logflare.Google.BigQuery.GCPConfig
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
  @query_datasets_key "bigquery_query_datasets"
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

  @fields @user_allowed_fields ++
            [
              :email,
              :provider,
              :provider_uid,
              :valid_google_account,
              :partner_upgraded,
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
  Casts the fields of the account settings form.

  Sign-in fields such as `:email` and plan fields such as `:partner_upgraded` are set through
  `changeset/2` instead.
  """
  def user_allowed_changeset(user, attrs) do
    user
    |> hide_bigquery_defaults()
    |> cast(attrs, @user_allowed_fields)
    |> cast_assoc(:team)
    |> default_validations(user)
    |> validate_shared_project_dataset(user)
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
    |> validate_own_gcp_project()
    |> validate_gcp_project(:bigquery_project_id, user_id: user.id)
  end

  defp validate_shared_project_dataset(changeset, %__MODULE__{} = user) do
    project_id = get_field(changeset, :bigquery_project_id)
    shared_project? = is_nil(project_id) or GCPConfig.default_project?(project_id)
    own_dataset_id = generate_bq_dataset_id(user.id)

    # Accounts on the shared project use the dataset named after their id, so a custom name
    # needs the account's own project. Leaving an own project clears a stored custom name
    # rather than failing the update.
    cond do
      not shared_project? ->
        changeset

      custom_dataset_id?(get_change(changeset, :bigquery_dataset_id), own_dataset_id) ->
        add_error(
          changeset,
          :bigquery_dataset_id,
          "can only be customized with your own BigQuery project"
        )

      Map.has_key?(changeset.changes, :bigquery_project_id) and
          custom_dataset_id?(get_field(changeset, :bigquery_dataset_id), own_dataset_id) ->
        put_change(changeset, :bigquery_dataset_id, nil)

      true ->
        changeset
    end
  end

  defp custom_dataset_id?(nil, _own_dataset_id), do: false
  defp custom_dataset_id?(dataset_id, own_dataset_id), do: dataset_id != own_dataset_id

  @spec validate_own_gcp_project(Ecto.Changeset.t()) :: Ecto.Changeset.t()
  defp validate_own_gcp_project(changeset) do
    if SingleTenant.single_tenant?() do
      changeset
    else
      validate_change(changeset, :bigquery_project_id, &refuse_default_project/2)
    end
  end

  defp refuse_default_project(field, project_id) do
    if GCPConfig.default_project?(project_id),
      do: [{field, "must be a Google Cloud project you own"}],
      else: []
  end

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

  def validate_gcp_project(changeset, field, options \\ [])

  def validate_gcp_project(%Ecto.Changeset{valid?: false} = changeset, _field, _options),
    do: changeset

  def validate_gcp_project(changeset, field, options) do
    project_id = get_field(changeset, :bigquery_project_id)

    if gcp_dataset_changed?(changeset, project_id) do
      check_gcp_dataset(changeset, field, project_id, options)
    else
      changeset
    end
  end

  # The dataset an account writes to is the stored name in the stored project, so either one
  # changing points the account at a different dataset.
  defp gcp_dataset_changed?(_changeset, nil), do: false
  defp gcp_dataset_changed?(%{changes: %{bigquery_project_id: _}}, _project_id), do: true

  defp gcp_dataset_changed?(%{changes: %{bigquery_dataset_id: _}}, project_id),
    do: not GCPConfig.default_project?(project_id)

  defp gcp_dataset_changed?(_changeset, _project_id), do: false

  defp check_gcp_dataset(changeset, field, project_id, options) do
    user_id = options[:user_id]

    dataset_id =
      get_field(changeset, :bigquery_dataset_id) || "#{user_id}" <> GCPConfig.dataset_id_append()

    location = get_field(changeset, :bigquery_dataset_location) || @default_dataset_location

    case BigQuery.create_dataset(user_id, dataset_id, location, project_id) do
      {:ok, _} ->
        changeset

      {:error, %Tesla.Env{status: 409}} ->
        if BigQuery.account_dataset?(user_id, project_id, dataset_id),
          do: changeset,
          else: add_error(changeset, :bigquery_dataset_id, existing_dataset_message(user_id))

      {:error, message} ->
        error_message = BigQuery.GenUtils.get_tesla_error_message(message)
        add_error(changeset, field, options[:message] || "#{error_message}")
    end
  end

  defp existing_dataset_message(user_id),
    do:
      "already exists in this project. To use it, add the label logflare_account=#{user_id} " <>
        "to the dataset in BigQuery."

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

  @doc """
  Returns the datasets in the account's own BigQuery project that its queries may name: the
  dataset it writes to, plus any `"project.dataset"` entry under the `"bigquery_query_datasets"`
  metadata key whose project is the account's current project. That key is not part of the
  account settings form, so only an admin can set it.
  """
  @spec bigquery_query_datasets(t()) :: [String.t()]
  def bigquery_query_datasets(%__MODULE__{} = user) do
    [
      user.bigquery_dataset_id || generate_bq_dataset_id(user)
      | extra_query_datasets(user.metadata, user.bigquery_project_id)
    ]
  end

  @doc "The metadata key listing extra datasets an account's queries may name."
  @spec query_datasets_key() :: String.t()
  def query_datasets_key, do: @query_datasets_key

  # Entries name their project so that changing the account's project drops them.
  defp extra_query_datasets(%{@query_datasets_key => entries}, project_id)
       when is_list(entries) and is_non_empty_binary(project_id) do
    prefix = project_id <> "."

    for entry <- entries,
        is_non_empty_binary(entry),
        String.starts_with?(entry, prefix),
        dataset = String.replace_prefix(entry, prefix, ""),
        dataset != "" and not String.contains?(dataset, "."),
        do: dataset
  end

  defp extra_query_datasets(_metadata, _project_id), do: []

  def generate_bq_dataset_id(%__MODULE__{id: id}), do: generate_bq_dataset_id(id)

  def generate_bq_dataset_id(id) do
    "#{id}" <> GCPConfig.dataset_id_append()
  end
end
