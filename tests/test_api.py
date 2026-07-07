def test_api_health_and_prediction(api_client) -> None:
    assert api_client.get("/health").json() == {"status": "healthy", "version": "0.2.0"}
    response = api_client.post(
        "/predict",
        json={
            "event_id": "e1",
            "amount": 100,
            "hour": 12,
            "account_age_days": 100,
            "label": 0,
        },
    )
    assert response.status_code == 200
    assert 0 <= response.json()["fraud_probability"] <= 1
    assert "correct" in response.json()
