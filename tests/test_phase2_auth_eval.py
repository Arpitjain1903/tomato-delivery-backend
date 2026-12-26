from sqlalchemy import select

from app.auth.models import Restaurant, Rider, User
from app.core.config import settings


async def test_register_login_me_customer(api_client, db_session):
    reg = await api_client.post(
        "/api/auth/register",
        json={
            "email": "alice@example.com",
            "password": "password123",
            "role": "customer",
            "full_name": "Alice Customer",
        },
    )
    assert reg.status_code == 201, reg.text
    data = reg.json()
    assert data["token_type"] == "bearer"
    assert data["user"]["role"] == "customer"
    assert data["user"]["email"] == "alice@example.com"
    token = data["access_token"]

    # Duplicate email returns 409 in standard error format
    dup = await api_client.post(
        "/api/auth/register",
        json={"email": "alice@example.com", "password": "password123", "role": "customer"},
    )
    assert dup.status_code == 409
    assert dup.json()["error"]["code"] == "EMAIL_EXISTS"

    # Login succeeds with valid password
    login_ok = await api_client.post(
        "/api/auth/login",
        json={"email": "alice@example.com", "password": "password123"},
    )
    assert login_ok.status_code == 200
    assert login_ok.json()["user"]["id"] == data["user"]["id"]

    # Password is stored hashed in real Postgres
    stored = (
        await db_session.execute(select(User).where(User.email == "alice@example.com"))
    ).scalar_one()
    assert stored.password_hash != "password123"
    assert stored.password_hash.startswith("$2")

    # Wrong password returns 401
    login_bad = await api_client.post(
        "/api/auth/login",
        json={"email": "alice@example.com", "password": "wrong-password"},
    )
    assert login_bad.status_code == 401
    assert login_bad.json()["error"]["code"] == "INVALID_CREDENTIALS"

    # /me returns user
    me_res = await api_client.get("/api/auth/me", headers={"Authorization": f"Bearer {token}"})
    assert me_res.status_code == 200
    assert me_res.json()["id"] == data["user"]["id"]

    # Missing token returns 401
    no_auth = await api_client.get("/api/auth/me")
    assert no_auth.status_code == 401
    assert no_auth.json()["error"]["code"] == "MISSING_TOKEN"


async def test_public_register_cannot_create_admin(api_client):
    res = await api_client.post(
        "/api/auth/register",
        json={
            "email": "hacker@example.com",
            "password": "password123",
            "role": "admin",
        },
    )
    assert res.status_code == 403
    assert res.json()["error"]["code"] == "ADMIN_FORBIDDEN"


async def test_register_restaurant_and_rider_details(api_client, db_session):
    rest_no_loc = await api_client.post(
        "/api/auth/register",
        json={
            "email": "noloc@rest.local",
            "password": "password123",
            "role": "restaurant",
            "restaurant_name": "NoLoc Pizza",
        },
    )
    assert rest_no_loc.status_code == 400
    assert rest_no_loc.json()["error"]["code"] == "LOCATION_REQUIRED"

    rest = await api_client.post(
        "/api/auth/register",
        json={
            "email": "pizza@rest.local",
            "password": "password123",
            "role": "restaurant",
            "restaurant_name": "Tomato Pizza",
            "location": {"lat": 28.6139, "lng": 77.2090},
        },
    )
    assert rest.status_code == 201, rest.text
    rest_id = rest.json()["user"]["id"]
    assert rest.json()["user"]["location"] == {"lat": 28.6139, "lng": 77.2090}

    rider = await api_client.post(
        "/api/auth/register",
        json={
            "email": "r1@rider.local",
            "password": "password123",
            "role": "rider",
            "full_name": "Rider One",
            "capacity": 3,
        },
    )
    assert rider.status_code == 201, rider.text
    rider_id = rider.json()["user"]["id"]
    assert rider.json()["user"]["capacity"] == 3
    assert rider.json()["user"]["load"] == 0

    assert (await db_session.execute(select(Restaurant).where(Restaurant.id == rest_id))).scalar_one()
    db_rider = (await db_session.execute(select(Rider).where(Rider.id == rider_id))).scalar_one()
    assert db_rider.capacity == 3
    assert db_rider.load == 0


async def test_eval_actors_contract_and_env_flag(api_client, db_session, monkeypatch):
    # Disabled -> 404
    monkeypatch.setattr(settings, "eval_enabled", False)
    off_res = await api_client.post(
        "/api/eval/actors",
        json={
            "riders": 2,
            "restaurants": 1,
            "customers": 1,
            "near": {"lat": 28.6139, "lng": 77.2090},
            "rider_capacity": 2,
        },
    )
    assert off_res.status_code == 404
    assert off_res.json()["error"]["code"] == "NOT_FOUND"

    # Enabled -> exact response shape + actors near given point
    monkeypatch.setattr(settings, "eval_enabled", True)
    res = await api_client.post(
        "/api/eval/actors",
        json={
            "riders": 3,
            "restaurants": 2,
            "customers": 2,
            "near": {"lat": 28.6139, "lng": 77.2090},
            "rider_capacity": 2,
        },
    )
    assert res.status_code == 200, res.text
    body = res.json()
    assert set(body.keys()) == {"riders", "restaurants", "customers"}
    assert len(body["riders"]) == 3
    assert len(body["restaurants"]) == 2
    assert len(body["customers"]) == 2

    for r in body["riders"]:
        assert set(r.keys()) == {"id", "token", "capacity"}
        assert r["capacity"] == 2
    for rest in body["restaurants"]:
        assert set(rest.keys()) == {"id", "token"}
        db_rest = (
            await db_session.execute(select(Restaurant).where(Restaurant.id == rest["id"]))
        ).scalar_one()
        assert abs(db_rest.lat - 28.6139) <= 0.006
        assert abs(db_rest.lng - 77.2090) <= 0.006
    for c in body["customers"]:
        assert set(c.keys()) == {"id", "token"}

    # Returned tokens actually authenticate against /api/auth/me
    rider_tok = body["riders"][0]["token"]
    me_res = await api_client.get("/api/auth/me", headers={"Authorization": f"Bearer {rider_tok}"})
    assert me_res.status_code == 200
    assert me_res.json()["id"] == body["riders"][0]["id"]
    assert me_res.json()["role"] == "rider"
