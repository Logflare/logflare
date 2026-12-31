defmodule Logflare.PartnerTest do
  use Logflare.DataCase

  import Ecto.Query

  alias Logflare.Partners
  alias Logflare.Repo
  alias Logflare.User

  describe "get/1" do
    test "returns the partner with given id" do
      partner = insert(:partner)
      assert partner == Partners.get_partner(partner.id)
    end
  end

  describe "new_partner/2" do
    test "inserts a new partner" do
      {:ok, partner} = Partners.create_partner(TestUtils.random_string())
      assert partner
      assert partner.token
    end
  end

  describe "list_partners/0" do
    test "lists all partners" do
      partner = insert(:partner)
      assert [partner] == Partners.list_partners()
    end
  end

  describe "create_user/2" do
    test "creates new user and associates with given partner" do
      partner = insert(:partner)
      email = TestUtils.gen_email()

      assert {:ok, user} = Partners.create_user(partner, %{"email" => email})
      assert user.partner_id == partner.id
      assert Repo.preload(user, :partner).partner.id == partner.id
    end

    test "keeps the partner's metadata except the query datasets key" do
      partner = insert(:partner)

      metadata = %{"project_ref" => "abc", User.query_datasets_key() => ["reports"]}

      assert {:ok, user} =
               Partners.create_user(partner, %{
                 "email" => TestUtils.gen_email(),
                 "metadata" => metadata
               })

      assert Repo.reload!(user).metadata == %{"project_ref" => "abc"}
    end

    test "creates the user on the default BigQuery dataset" do
      partner = insert(:partner)

      assert {:ok, user} =
               Partners.create_user(partner, %{
                 "email" => TestUtils.gen_email(),
                 "bigquery_dataset_id" => "reports"
               })

      user = Repo.reload!(user)
      assert user.bigquery_project_id == nil
      assert user.bigquery_dataset_id == nil
      assert user.partner_id == partner.id
    end

    test "sets only the profile and plan fields from the params" do
      partner = insert(:partner)

      profile = %{
        "name" => "Name",
        "company" => "Company",
        "phone" => "123",
        "image" => "https://example.com/image.png",
        "email_preferred" => String.downcase(TestUtils.gen_email()),
        "email_me_product" => true,
        "partner_upgraded" => true
      }

      other = %{
        "api_key" => "a-key",
        "old_api_key" => "an-old-key",
        "token" => Ecto.UUID.generate(),
        "provider_uid" => "a-uid",
        "api_quota" => 1337,
        "billing_enabled" => false,
        "endpoints_beta" => true,
        "valid_google_account" => true
      }

      assert {:ok, user} =
               %{"email" => TestUtils.gen_email()}
               |> Map.merge(profile)
               |> Map.merge(other)
               |> then(&Partners.create_user(partner, &1))

      user = Repo.reload!(user)

      for {key, value} <- profile do
        assert Map.fetch!(user, String.to_existing_atom(key)) == value
      end

      for {key, value} <- other do
        refute Map.fetch!(user, String.to_existing_atom(key)) == value
      end
    end

    test "creates a user without metadata" do
      partner = insert(:partner)

      assert {:ok, user} = Partners.create_user(partner, %{"email" => TestUtils.gen_email()})
      assert Repo.reload!(user).metadata == nil
    end
  end

  describe "get_partner_by_uuid/1" do
    test "nil if not found" do
      assert is_nil(Partners.get_partner_by_uuid(TestUtils.gen_uuid()))
    end

    test "partner struct if exists" do
      %{token: token} = partner = insert(:partner)
      assert partner == Partners.get_partner_by_uuid(token)
    end
  end

  describe "delete_partner_by_token/1" do
    test "deletes partner using token" do
      %{token: token} = insert(:partner)
      assert {:ok, _} = Partners.delete_partner_by_token(token)
    end
  end

  describe "get_user_by_uuid/2" do
    test "fetches user if user was created by given partner" do
      partner = insert(:partner)
      email = TestUtils.gen_email()
      {:ok, %{id: id} = user} = Partners.create_user(partner, %{"email" => email})
      assert %User{id: ^id} = Partners.get_user_by_uuid(partner, user.token)
    end

    test "nil if user was not created by given partner" do
      partner = insert(:partner)
      email = TestUtils.gen_email()

      {:ok, %{token: token}} = Partners.create_user(insert(:partner), %{"email" => email})

      assert is_nil(Partners.get_user_by_uuid(partner, token))
    end
  end

  describe "delete_user/2" do
    test "deletes user and removes association with partner" do
      TestUtils.expect_set_iam_policy()

      partner = insert(:partner)

      {:ok, %{id: id} = user} = Partners.create_user(partner, %{"email" => TestUtils.gen_email()})

      assert {:ok, %{id: _}} =
               Partners.create_user(partner, %{"email" => TestUtils.gen_email()})

      assert {:ok, %User{id: ^id}} = Partners.delete_user(partner, user)
      refute Partners.get_user_by_uuid(partner, user.token)
    end

    test "does not delete user if user was created by another partner" do
      partner = insert(:partner)
      {:ok, user} = Partners.create_user(insert(:partner), %{"email" => TestUtils.gen_email()})
      assert {:error, :not_found} = Partners.delete_user(partner, user)
    end
  end

  test "upgrade_user/2, downgrade_user/2, user_upgraded?/1" do
    partner = insert(:partner)
    user = insert(:user, partner: partner)
    assert Partners.user_upgraded?(user) == false
    assert {:ok, %User{partner_upgraded: true} = user} = Partners.upgrade_user(user)
    assert Partners.user_upgraded?(user)

    assert {:ok, %User{partner_upgraded: false} = user} = Partners.downgrade_user(user)

    assert Partners.user_upgraded?(user) == false

    assert Partners.user_upgraded?(insert(:user)) == false

    assert {:error, :no_partner} = Partners.upgrade_user(insert(:user))
  end

  test "backwards compat: user upgrading with partner_users table, do upgrading" do
    partner = insert(:partner)
    user = insert(:user, partner: partner)

    Repo.insert_all("partner_users", [
      %{partner_id: partner.id, user_id: user.id, upgraded: false}
    ])

    assert Partners.user_upgraded?(user) == false
    assert {:ok, %User{partner_upgraded: true} = user} = Partners.upgrade_user(user)
    assert Repo.one(from(pu in "partner_users", select: pu.upgraded)) == true
    assert Partners.user_upgraded?(user)
  end

  test "backwards compat: user downgrading with partner_users table, do downgrade" do
    partner = insert(:partner)
    user = insert(:user, partner: partner, partner_upgraded: true)

    Repo.insert_all("partner_users", [%{partner_id: partner.id, user_id: user.id, upgraded: true}])

    assert Partners.user_upgraded?(user)

    assert {:ok, %User{partner_upgraded: false} = user} = Partners.downgrade_user(user)

    refute Partners.user_upgraded?(user)
    refute Repo.one(from(pu in "partner_users", select: pu.upgraded))
  end
end
