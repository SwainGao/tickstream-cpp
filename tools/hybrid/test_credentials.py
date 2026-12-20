"""No system keyring or live credentials are touched."""
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import credentials


class CredentialTest(unittest.TestCase):
    def test_reference_contains_only_non_secret_selectors(self):
        template = Path(__file__).resolve().parents[2] / "config/hybrid.example.json"
        self.assertEqual(credentials.reference(template), ("TICKSTREAM_API_KEY", "example-si-l1"))

    def test_environment_does_not_need_a_private_file(self):
        with patch("credentials.reference", side_effect=FileNotFoundError), patch.dict(
                "os.environ", {"TICKSTREAM_API_KEY": "dummy-env"}, clear=True):
            self.assertEqual(credentials.load(False), "dummy-env")

    def test_wrong_reference_rejected_before_lookup(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "profile.json"
            for obj in ({"environment": "DIFFERENT", "keyring_profile": "test"},
                        {"environment": "TICKSTREAM_API_KEY", "keyring_profile": "../foo"},
                        {"environment": "TICKSTREAM_API_KEY", "keyring_profile": "test", "value": 1}):
                path.write_text(json.dumps(obj))
                with self.assertRaises(ValueError):
                    credentials.reference(path)

    @patch("credentials.reference", return_value=("TICKSTREAM_API_KEY", "mock-profile"))
    def test_keyring_never_falls_back_to_environment(self, _reference):
        with patch("credentials.backend") as backend, patch.dict(
                "os.environ", {"TICKSTREAM_API_KEY": "dummy-env"}, clear=True):
            self.assertEqual(credentials.load(False), "dummy-env")
            backend.assert_not_called()
            service = Mock()
            backend.return_value = (service, object())
            service.password_lookup_sync.return_value = None
            self.assertIsNone(credentials.load(True))
            service.password_lookup_sync.return_value = "dummy-keyring"
            self.assertEqual(credentials.load(True), "dummy-keyring")

    def test_insecure_prompt_never_stores(self):
        with patch("credentials.backend") as backend, patch("sys.stdin.isatty", return_value=False):
            self.assertFalse(credentials.store())
            backend.assert_not_called()

    @patch("credentials.reference", return_value=("TICKSTREAM_API_KEY", "mock-profile"))
    def test_prompt_stores_only_to_secret_service(self, _reference):
        with patch("credentials.backend") as backend, patch("sys.stdin.isatty", return_value=True), \
                patch("getpass.getpass", return_value="dummy-value"), patch("builtins.print") as log:
            service = Mock()
            backend.return_value = (service, object())
            service.password_store_sync.return_value = True
            self.assertTrue(credentials.store())
            self.assertEqual(service.password_store_sync.call_args.args[-2], "dummy-value")
            log.assert_not_called()


if __name__ == "__main__":
    unittest.main()
