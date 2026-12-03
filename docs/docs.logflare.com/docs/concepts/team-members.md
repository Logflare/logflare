---
sidebar_position: 8
---

# Team Members

Manage the members of your team with the Management API. An infrastructure as code (IaC) tool, such as `logflare-iac`, can use it to keep team access in code. Use an access token with the `private` scope. Get the team token from `GET /api/teams`.

## Add a member

```bash
curl -X POST 'https://api.logflare.app/api/teams/YOUR-TEAM-TOKEN/members' \
  -H 'X-API-KEY: YOUR-ACCESS-TOKEN' \
  -H 'Content-Type: application/json' \
  -d '{"email": "dev@example.com"}'
```

The member is `pending`. The person joins the team the next time they sign in with that email. The sign-in provider must verify the email: Google, GitHub, or the email link. Logflare does not send an email. Tell the person to sign in.

A pending member expires after 30 days. An expired member cannot join and does not use a team slot. Add the email again to renew it.

Emails are not case-sensitive. Pending members count toward the team member limit of your plan.

The request returns `201` for a new or renewed member. It returns `200` with the member when the email is already an active or pending member. An invalid email, an unknown field, the owner email, or a full team returns `422`.

## List members

`GET /api/teams/YOUR-TEAM-TOKEN/members` returns each member with `email`, `name`, `status` (`pending`, `active` or `expired`), `inserted_at` and `updated_at`. The account owner is not in the list.

## Remove a member

`DELETE /api/teams/YOUR-TEAM-TOKEN/members/dev@example.com` returns `204`. An active member loses access at once. The request also removes a pending or expired member. You cannot remove the account owner.

## Managed accounts

While the account has `managed_by` set (see [Managed Resources](./managed-resources.md)), the web UI cannot invite or remove members or change the account owner, and an invite link cannot add a new member. The API still works.
