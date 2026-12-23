from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from source_bundle import project_lock


class SourceProjection(unittest.TestCase):
    def test_unknown_policy_is_rejected_before_rewrite(self):
        workspace = (Path(__file__).resolve().parents[1] / "native/Cargo.toml").read_text()
        with TemporaryDirectory() as directory:
            manifest = Path(directory) / "Cargo.toml"
            for section in ("profile.release", "workspace.metadata"):
                data = workspace + f"\n[{section}]\n"
                manifest.write_text(data)
                with self.assertRaisesRegex(ValueError, "unexpected workspace"):
                    project_lock(manifest.parent, "apps/sub")
                self.assertEqual(manifest.read_text(), data)


if __name__ == "__main__":
    unittest.main()
