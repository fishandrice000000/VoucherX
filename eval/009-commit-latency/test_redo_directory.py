"""在临时目录产生真实 inotify rename，核对单调时钟、cookie 和目录 inode。"""

import os
from pathlib import Path
from tempfile import TemporaryDirectory
import time
import unittest

from redo_directory import DirectoryWatch, MYSQL_DIR


class RedoDirectoryTest(unittest.TestCase):
    def test_real_rename_and_directory_inode_snapshots(self):
        with TemporaryDirectory() as directory:
            datadir = Path(directory)
            redo = datadir / "#innodb_redo"
            redo.mkdir()
            before = redo / "#ib_redo25_tmp"
            after = redo / "#ib_redo25"
            before.touch()
            proc = Path("/proc") / str(os.getpid())
            with DirectoryWatch(proc, datadir) as watch:
                watch.poll()
                rename_lo = time.monotonic_ns()
                before.rename(after)
                rename_hi = time.monotonic_ns()
                watch.poll()
                rows = watch.finish()
            setup, moved_from, moved_to, complete = rows["renames"]
            self.assertEqual((setup["type"], complete["type"]), ("setup", "complete"))
            self.assertEqual((setup["pid"], setup["dev"], setup["ino"]),
                             (os.getpid(), redo.stat().st_dev, redo.stat().st_ino))
            self.assertEqual((moved_from["mask"], moved_to["mask"]), (0x40, 0x80))
            self.assertEqual((moved_from["name"], moved_to["name"]), (before.name, after.name))
            self.assertEqual(moved_from["cookie"], moved_to["cookie"])
            self.assertGreater(moved_to["cookie"], 0)
            for row in (moved_from, moved_to):
                self.assertEqual(row["wd"], setup["wd"])
                self.assertLessEqual(row["prior_poll_mono_ns"], rename_lo)
                self.assertGreaterEqual(row["read_mono_ns"], rename_hi)
            self.assertGreaterEqual(complete["mono_ns"], moved_to["read_mono_ns"])
            self.assertEqual(len(rows["directories"]), 2)
            for stat in rows["directories"]:
                self.assertEqual(stat["directories"][MYSQL_DIR + "/#innodb_redo"]["ino"], redo.stat().st_ino)
                self.assertEqual(stat["identity"]["pid"], os.getpid())
                self.assertEqual(stat["identity"]["boot_id"], setup["boot_id"])
                self.assertLessEqual(stat["started_mono_ns"], stat["finished_mono_ns"])


if __name__ == "__main__":
    unittest.main()
