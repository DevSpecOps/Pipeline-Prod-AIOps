import random
import time
from locust import HttpUser, task, between


class MLUser(HttpUser):
    wait_time = between(0.5, 2)

    @task(3)
    def predict_cache_hit(self):
        self.client.get(
            "/predict/13?amount=200",
            name="/predict (cache hit)"
        )

    @task(1)
    def predict_cache_miss(self):
        user_id = time.time_ns()
        amount = round(random.uniform(500, 30000), 2)
        self.client.get(
            f"/predict/{user_id}?amount={amount}",
            name="/predict (cache miss)"
        )

    @task(1)
    def health(self):
        self.client.get("/health")
