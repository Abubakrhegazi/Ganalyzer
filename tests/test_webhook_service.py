import pytest
from unittest.mock import AsyncMock, patch, MagicMock
from app.services.webhook_service import WebhookService
from app.exceptions import WebhookDeliveryError


@pytest.mark.asyncio
async def test_deliver_success():
    mock_response = MagicMock()
    mock_response.status_code = 200

    with patch("app.services.webhook_service.httpx.AsyncClient") as MockClient:
        instance = MockClient.return_value.__aenter__.return_value
        instance.post = AsyncMock(return_value=mock_response)

        svc = WebhookService(timeout_seconds=5)
        result = await svc.deliver("https://example.com/hook", {"job_id": "abc"})

    assert result is True


@pytest.mark.asyncio
async def test_deliver_raises_on_4xx():
    mock_response = MagicMock()
    mock_response.status_code = 400

    with patch("app.services.webhook_service.httpx.AsyncClient") as MockClient:
        instance = MockClient.return_value.__aenter__.return_value
        instance.post = AsyncMock(return_value=mock_response)

        svc = WebhookService(timeout_seconds=5)
        with pytest.raises(WebhookDeliveryError):
            await svc.deliver("https://example.com/hook", {"job_id": "abc"})


@pytest.mark.asyncio
async def test_deliver_raises_on_connection_error():
    import httpx
    with patch("app.services.webhook_service.httpx.AsyncClient") as MockClient:
        instance = MockClient.return_value.__aenter__.return_value
        instance.post = AsyncMock(side_effect=httpx.ConnectError("refused"))

        svc = WebhookService(timeout_seconds=5)
        with pytest.raises(WebhookDeliveryError):
            await svc.deliver("https://example.com/hook", {"job_id": "abc"})
