from locust import HttpUser, task, constant


class ZohalUser(HttpUser):
    wait_time = constant(0)

    @task
    def process_request(self):
        payload = {
            "message": "zohal load test",
        }

        with self.client.post(
            "/v1/process",
            json=payload,
            name="/v1/process",
            catch_response=True,
        ) as response:

            if response.status_code == 200:
                response.success()
            else:
                response.failure(
                    f"HTTP {response.status_code}: {response.text[:200]}"
                )
