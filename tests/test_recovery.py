import asyncio
import importlib
import socket
import threading
import time
import os
import unittest
from unittest.mock import AsyncMock, patch

from fastapi.testclient import TestClient


class RecoveryTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # Import the application without production settings or cloud credentials.
        config = {
            "DATABASE_URL": "postgresql://fixture@localhost/fixture",
            "WEBHOOK_TOKEN": "fixture-webhook-token",
            "AWS_EC2_METADATA_DISABLED": "true",
        }
        with patch.dict(os.environ, config, clear=True):
            cls.admin = importlib.import_module("admin")
            cls.core = importlib.import_module("core")

    def wait_for_database(self, client):
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            response = client.get("/health")
            if response.status_code == 200:
                return response
            time.sleep(0.02)
        self.fail("database did not become ready")

    def test_dns_failure_blocks_routes_and_recovers_with_outreach_paused(self):
        recovered = threading.Event()
        pool = AsyncMock()
        pool.fetchval.return_value = 1
        attempts = 0

        async def connect(*args, **kwargs):
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise socket.gaierror(-2, "fixture host could not resolve")
            while not recovered.is_set():
                await asyncio.sleep(0.01)
            return pool

        with (
            patch.object(self.core.asyncpg, "create_pool", side_effect=connect),
            patch.object(self.core, "scheduler_loop", new_callable=AsyncMock) as scheduler,
            TestClient(self.admin.app) as client,
        ):
            self.assertEqual(client.get("/live").status_code, 200)
            self.assertEqual(client.get("/health").json(), {"ok": False, "database": False})
            self.assertEqual(client.get("/health").status_code, 503)
            self.assertEqual(client.post("/webhook/lead").status_code, 503)
            self.assertEqual(client.post("/admin/broadcast-email").status_code, 503)
            recovered.set()
            self.assertFalse(self.wait_for_database(client).json()["outreach_enabled"])
            pool.fetchval.side_effect = OSError("fixture disconnect")
            self.assertEqual(client.get("/health").status_code, 503)
            scheduler.assert_not_called()
        self.assertEqual(attempts, 2)
        pool.close.assert_awaited_once()

    def test_missing_database_url_keeps_liveness_without_connecting(self):
        with (
            patch.object(self.core, "DATABASE_URL", None),
            patch.object(self.core.asyncpg, "create_pool") as connect,
            TestClient(self.admin.app) as client,
        ):
            self.assertEqual(client.get("/live").status_code, 200)
            self.assertEqual(client.get("/health").status_code, 503)
            self.assertEqual(client.get("/unsubscribe").status_code, 503)
            connect.assert_not_called()

    def test_recovery_accepts_intake_without_starting_outreach(self):
        pool = AsyncMock()
        pool.fetchrow.return_value = None
        pool.fetchval.side_effect = lambda query, *args: 1 if query == "SELECT 1" else 41
        with (
            patch.object(self.core.asyncpg, "create_pool", new=AsyncMock(return_value=pool)),
            patch.object(self.core, "scheduler_loop", new_callable=AsyncMock) as scheduler,
            patch.object(self.core, "push_calltools", new_callable=AsyncMock) as calltools,
            TestClient(self.admin.app) as client,
        ):
            self.assertFalse(self.wait_for_database(client).json()["outreach_enabled"])
            headers = {"x-webhook-token": "fixture-webhook-token"}
            result = client.post("/webhook/lead", headers=headers, json={"email": "fixture@example.test"})
            self.assertEqual(result.json(), {"ok": True, "lead_id": 41, "outreach_held": True})
            self.assertTrue(any("outreach_held" in call.args for call in pool.fetchval.await_args_list))
            self.assertFalse(any("INSERT INTO steps" in args.args[0] for args in pool.execute.await_args_list))
            result = client.post("/admin/broadcast-email", headers=headers, json={"subject": "Fixture"})
            self.assertEqual(result.status_code, 409)
            scheduler.assert_not_called()
            calltools.assert_not_called()
            pool.fetch.assert_not_called()

    def test_missing_token_fails_closed(self):
        pool = AsyncMock()
        pool.fetchval.return_value = 1
        with (
            patch.object(self.core, "WEBHOOK_TOKEN", ""),
            patch.object(self.core.asyncpg, "create_pool", new=AsyncMock(return_value=pool)),
            TestClient(self.admin.app) as client,
        ):
            self.wait_for_database(client)
            result = client.post("/webhook/lead", json={"email": "fixture@example.test"})
        self.assertEqual(result.status_code, 503)
