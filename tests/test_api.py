import time

from fastapi.testclient import TestClient

from app.main import app


def test_api_flow():
    with TestClient(app) as c:
        assert c.get("/health").json() == {"status": "ok"}
        r = c.post("/tasks", json={"type": "sum", "payload": {"numbers": [2, 3]}})
        assert r.status_code == 201
        tid = r.json()["id"]
        for _ in range(100):
            if c.get(f"/tasks/{tid}").json()["status"] == "done":
                break
            time.sleep(0.02)
        assert c.get(f"/tasks/{tid}").json()["result"] == {"sum": 5}
        assert c.post("/tasks", json={"type": "bogus"}).status_code == 422
        assert c.get("/tasks/missing").status_code == 404
        d = c.post("/tasks", json={"type": "fail", "max_retries": 0}).json()["id"]
        for _ in range(100):
            if c.get(f"/tasks/{d}").json()["status"] == "dead":
                break
            time.sleep(0.02)
        assert d in [t["id"] for t in c.get("/dlq").json()]
        assert c.post(f"/tasks/{tid}/requeue").status_code == 409
        s = c.get("/stats").json()
        assert s["done"] >= 1 and s["dead"] >= 1
        assert "Task Processing Platform" in c.get("/").text
