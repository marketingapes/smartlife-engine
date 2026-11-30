"""Offline regressions: importing an app must not initialize email providers."""
import importlib
import os
import sys
import unittest
from unittest.mock import AsyncMock, Mock, patch

import boto3
import httpx
from botocore.credentials import InstanceMetadataProvider


MODULES = ("app", "main", "engine", "core")
TEST_ENV = {"DATABASE_URL": "postgresql://unused.invalid/test", "EMAIL_PROVIDER": "gmail"}


class StartupTests(unittest.TestCase):
    def load_module(self, name):
        sys.modules.pop(name, None)
        self.addCleanup(sys.modules.pop, name, None)
        return importlib.import_module(name)

    def setUp(self):
        # Never inherit credentials, local profiles, or delivery settings.
        self.env = patch.dict(os.environ, TEST_ENV, clear=True)
        self.env.start()
        self.addCleanup(self.env.stop)
        self.session = patch.object(boto3, "DEFAULT_SESSION", None)
        self.session.start()
        self.addCleanup(self.session.stop)
        self.network = patch("socket.socket.connect", side_effect=AssertionError("network forbidden"))
        self.network.start()
        self.addCleanup(self.network.stop)

    def test_import_does_not_resolve_aws_credentials(self):
        for name in MODULES:
            with self.subTest(module=name), patch.object(
                InstanceMetadataProvider, "load", side_effect=RuntimeError("metadata lookup forbidden")
            ) as metadata, patch("asyncpg.create_pool") as database, patch(
                "asyncio.create_task"
            ) as schedule:
                self.load_module(name)
                metadata.assert_not_called()
                database.assert_not_called()
                schedule.assert_not_called()

    def test_admin_import_does_not_initialize_ses(self):
        sys.modules.pop("core", None)
        self.addCleanup(sys.modules.pop, "core", None)
        with patch("boto3.client", side_effect=AssertionError("provider initialization forbidden")):
            self.load_module("admin")

    def test_http_health_without_startup_or_delivery(self):
        async def request_health(module):
            # ASGITransport does not run lifespan, so this cannot start the scheduler.
            transport = httpx.ASGITransport(app=module.app)
            async with httpx.AsyncClient(transport=transport, base_url="http://test.invalid") as client:
                return await client.get("/health")

        for name in (*MODULES, "admin"):
            with self.subTest(module=name), patch(
                "boto3.client", side_effect=AssertionError("provider initialization forbidden")
            ) as provider, patch("asyncpg.create_pool") as database, patch(
                "asyncio.create_task"
            ) as schedule:
                module = self.load_module(name)
                implementation = module.core if name == "admin" else module
                with patch.object(implementation, "scheduler_loop", new=AsyncMock()) as scheduler:
                    response = implementation.asyncio.run(request_health(module))
                    self.assertEqual(response.status_code, 200)
                    self.assertIs(response.json()["ok"], True)
                    self.assertIs(response.json()["vapi_enabled"], False)
                    self.assertIn("time_pt", response.json())
                    scheduler.assert_not_called()
                provider.assert_not_called()
                database.assert_not_called()
                schedule.assert_not_called()

    def test_injected_ses_client_bypasses_factory(self):
        for name in MODULES:
            with self.subTest(module=name), patch(
                "boto3.client", side_effect=AssertionError("provider initialization forbidden")
            ) as provider:
                module = self.load_module(name)
                injected = Mock()
                with patch.object(module, "ses", injected):
                    if name == "core":
                        module.EMAIL_PROVIDER = "ses"
                        module.send_email_raw("test@example.invalid", "test", text="test")
                    else:
                        module.send_templated_email("test@example.invalid", "test-template", "Test", "test-token")
                    injected.send_email.assert_called_once()
                provider.assert_not_called()

    def test_ses_delivery_initializes_once_and_propagates_failure(self):
        for name in MODULES:
            with self.subTest(module=name), patch("boto3.client") as client:
                module = self.load_module(name)
                client.assert_not_called()
                client.return_value.send_email.side_effect = RuntimeError("SES unavailable")
                for _ in range(2):
                    with self.assertRaisesRegex(RuntimeError, "SES unavailable"):
                        if name == "core":
                            module.EMAIL_PROVIDER = "ses"
                            module.send_email_raw("test@example.invalid", "test", text="test")
                        else:
                            module.send_templated_email("test@example.invalid", "test-template", "Test", "test-token")
                client.assert_called_once_with(
                    "sesv2", region_name=module.AWS_REGION,
                    aws_access_key_id=None, aws_secret_access_key=None,
                )
                self.assertEqual(client.return_value.send_email.call_count, 2)

    def test_gmail_send_does_not_initialize_ses(self):
        with patch("boto3.client", side_effect=AssertionError("SES forbidden")):
            module = self.load_module("core")
            module.GMAIL_APP_PASSWORD = "test-only"
            with patch.object(module.smtplib, "SMTP_SSL") as smtp:
                self.assertEqual(module.send_email_raw("test@example.invalid", "test", text="test"), "gmail-smtp")
                smtp.return_value.__enter__.return_value.sendmail.assert_called_once()

    def test_database_failure_prevents_scheduler(self):
        for name in MODULES:
            with self.subTest(module=name), patch("boto3.client"):
                module = self.load_module(name)
                with patch.object(module.asyncpg, "create_pool", new=AsyncMock(side_effect=RuntimeError("database unavailable"))), patch.object(
                    module.asyncio, "create_task"
                ) as schedule:
                    with self.assertRaisesRegex(RuntimeError, "database unavailable"):
                        module.asyncio.run(module.startup())
                    schedule.assert_not_called()

    def test_missing_database_configuration_still_fails(self):
        with patch.dict(os.environ, {}, clear=True):
            for name in MODULES:
                with self.subTest(module=name), self.assertRaises(KeyError):
                    self.load_module(name)


if __name__ == "__main__":
    unittest.main()
