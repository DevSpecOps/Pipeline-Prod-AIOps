import random
from locust import HttpUser, task, between

class MLUser(HttpUser):
    wait_time = between(0.5, 2)

    @task(2)
    def predict_cached(self):
        user_id = 13
        amount = 200
        self.client.get(
            f"/predict/{user_id}?amount={amount}",
            name="/predict (cache hit)"
        )

    @task(2)
    def predict_uncached(self):
        user_id = random.randint(1, 1_000_000_000)
        amount = round(random.uniform(500, 200000), 2)
        self.client.get(
            f"/predict/{user_id}?amount={amount}",
            name="/predict (cache miss)"
        )

    @task(1)
    def health(self):
        self.client.get("/health")
