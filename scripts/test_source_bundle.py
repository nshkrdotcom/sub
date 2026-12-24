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


class WorkingTreeProjection(unittest.TestCase):
    def test_new_source_is_included_deleted_source_and_ignored_cache_are_absent(self):
        import subprocess
        from source_bundle import source_paths
        with TemporaryDirectory() as directory:
            root = Path(directory)
            subprocess.run(['git', 'init', '-q'], cwd=root, check=True)
            (root / '.gitignore').write_text('cache/\n')
            (root / 'src').mkdir()
            (root / 'src/old.ex').write_text('old')
            (root / 'src/keep.ex').write_text('keep')
            subprocess.run(['git', 'add', '.gitignore', 'src'], cwd=root, check=True)
            (root / 'src/old.ex').unlink()
            (root / 'src/new.ex').write_text('new')
            (root / 'cache').mkdir()
            (root / 'cache/data').write_text('private build cache')
            index = subprocess.check_output(['git', 'ls-files', '-s'], cwd=root)
            self.assertEqual(source_paths(root, ['src', 'cache']), ['src/keep.ex', 'src/new.ex'])
            self.assertEqual(subprocess.check_output(['git', 'ls-files', '-s'], cwd=root), index)


if __name__ == "__main__":
    unittest.main()
