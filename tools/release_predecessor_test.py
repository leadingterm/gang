import hashlib
import json
import tempfile
import unittest
from pathlib import Path

from release_predecessor import check, parse_checksums, prepare


TAG = "v0.4.9"
FIXTURE = "a" * 64
X86 = "b" * 64
ARM = "c" * 64
SUMS = (
    f"{X86}  gang-x86_64-unknown-linux-musl\n"
    f"{ARM}  gang-aarch64-unknown-linux-musl\n"
    f"{FIXTURE}  gang-upgrade-fixture.json\n"
)


class PredecessorTest(unittest.TestCase):
    def test_release_prep_advances_all_inputs_and_check_rejects_stale_pin(self):
        with tempfile.TemporaryDirectory() as scratch:
            pin = Path(scratch) / "predecessor.json"
            prepare(pin, "v0.4.8", SUMS)
            with self.assertRaisesRegex(ValueError, "latest published release is v0.4.9"):
                check(pin, TAG)
            prepare(pin, TAG, SUMS)
            check(pin, TAG)
            self.assertIn(X86, pin.read_text())
            self.assertIn(ARM, pin.read_text())
            self.assertEqual(json.loads(pin.read_text())["fixture"], FIXTURE)

    def test_failed_advancement_preserves_previous_pin(self):
        with tempfile.TemporaryDirectory() as scratch:
            pin = Path(scratch) / "predecessor.json"
            prepare(pin, "v0.4.8", SUMS)
            with self.assertRaisesRegex(ValueError, "gang-aarch64-unknown-linux-musl"):
                prepare(pin, TAG, SUMS.replace("gang-aarch64", "bad"))
            check(pin, "v0.4.8")

    def test_missing_duplicate_or_invalid_asset_digest_fails_closed(self):
        for sums in ("", SUMS + SUMS, SUMS.replace(X86, "b" * 63), SUMS.replace("gang-upgrade-fixture.json", "other")):
            with self.subTest(sums=sums), self.assertRaises(ValueError):
                parse_checksums(sums)

    def test_candidate_must_be_newer_than_predecessor_on_publication(self):
        with tempfile.TemporaryDirectory() as scratch:
            pin = Path(scratch) / "predecessor.json"
            prepare(pin, TAG, SUMS)
            for version in (TAG, "v0.4.8", "v0.4.9-rc.1"):
                with self.subTest(version=version), self.assertRaisesRegex(ValueError, "not newer"):
                    check(pin, TAG, version)
            check(pin, TAG, "v0.4.10")
            check(pin, TAG, "v0.4.10-rc.1")

    def test_only_existing_bootstrap_can_lack_published_fixture(self):
        with tempfile.TemporaryDirectory() as scratch:
            pin = Path(scratch) / "predecessor.json"
            local = pin.with_name(f"{TAG}-fixture.json")
            local.write_bytes(b"immutable fixture")
            digest = hashlib.sha256(local.read_bytes()).hexdigest()
            pin.write_text(json.dumps({"tag": TAG, "fixture": digest, "bootstrap": local.name}))
            legacy_sums = SUMS.replace("gang-upgrade-fixture.json", "other")
            prepare(pin, TAG, legacy_sums)
            with self.assertRaisesRegex(ValueError, "gang-upgrade-fixture.json"):
                prepare(pin, "v0.4.10", legacy_sums)
            local.write_bytes(b"unexpected fixture")
            with self.assertRaisesRegex(ValueError, "digest does not match"):
                check(pin, TAG)
            prepare(pin, "v0.4.10", SUMS)
            check(pin, "v0.4.10")
            self.assertNotIn("bootstrap", json.loads(pin.read_text()))
