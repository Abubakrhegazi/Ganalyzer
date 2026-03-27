import httpx

from app.exceptions import WebhookDeliveryError


class WebhookService:
    def __init__(self, timeout_seconds: int = 10):
        self._timeout = timeout_seconds

    async def deliver(self, url: str, payload: dict) -> bool:
        try:
            async with httpx.AsyncClient(timeout=self._timeout) as client:
                response = await client.post(url, json=payload)
            if response.status_code >= 400:
                raise WebhookDeliveryError(
                    f"Webhook returned {response.status_code} from {url}"
                )
            return True
        except WebhookDeliveryError:
            raise
        except httpx.HTTPError as e:
            raise WebhookDeliveryError(f"Webhook delivery failed: {e}") from e
