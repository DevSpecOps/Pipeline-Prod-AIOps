import random
import time
from locust import HttpUser, task, between


class MLUser(HttpUser):
    wait_time = between(0.5, 2)

    @task(3)
    def predict_cache_hit(self):
        with self.client.get(
            "/predict/13?amount=200",
            name="/predict (cache hit)",
            catch_response=True
        ) as resp:
            if resp.status_code != 200:
                resp.failure(f"Unexpected status: {resp.status_code}")
                return
            data = resp.json()
            if data.get("from_cache"):
                resp.success()
            else:
                resp.request_meta["name"] = "/predict (cache warmup/invalidated)"
                resp.success()

    @task(1)
    def predict_cache_miss(self):
        user_id = time.time_ns()
        amount = round(random.uniform(500, 30000), 2)
        with self.client.get(
            f"/predict/{user_id}?amount={amount}",
            name="/predict (cache miss)",
            catch_response=True
        ) as resp:
            if resp.status_code != 200:
                resp.failure(f"Unexpected status: {resp.status_code}")
                return
            data = resp.json()
            if data.get("from_cache"):
                resp.failure("Expected cache miss, got from_cache=True")
            else:
                resp.success()

    @task(1)
    def health(self):
        self.client.get("/health")
