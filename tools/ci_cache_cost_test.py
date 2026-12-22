import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import ci_cache_cost as cost


def varint(value):
    out = bytearray()
    while True:
        byte = value & 0x7F
        value >>= 7
        out.append(byte | (0x80 if value else 0))
        if not value:
            return bytes(out)


def field(number, value):
    if isinstance(value, int):
        return varint(number << 3) + varint(value)
    return varint(number << 3 | 2) + varint(len(value)) + value


def digest(hash_, size=1):
    return field(1, hash_.encode()) + field(2, size)


def stamp(seconds):
    whole = int(seconds)
    return field(1, whole) + field(2, int(round((seconds - whole) * 1e9)))


def result(seconds=None, outputs=(), trees=(), stdout=None, stderr=None):
    data = b"".join(field(2, field(1, b"out") + field(2, digest(h))) for h in outputs)
    data += b"".join(field(3, field(1, b"dir") + field(3, digest(h))) for h in trees)
    if stdout:
        data += field(6, digest(stdout))
    if stderr:
        data += field(8, digest(stderr))
    if seconds is not None:
        data += field(9, field(7, stamp(1000.0)) + field(8, stamp(1000.0 + seconds)))
    return data


def tree(*files):
    root = b"".join(field(1, field(1, b"f") + field(2, digest(h))) for h in files[:1])
    children = b"".join(field(2, field(1, field(1, b"f") + field(2, digest(h)))) for h in files[1:])
    return field(1, root) + children


def key(n):
    return f"{n:064x}"


class CacheCostTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="gang-cost-")
        self.addCleanup(self.temp.cleanup)
        self.disk = Path(self.temp.name) / "disk"

    def put(self, kind, n, data):
        path = self.disk / kind / key(n)[:2] / key(n)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)

    def prices(self):
        return {path: seconds for seconds, path in cost.price(self.disk)}

    def test_a_result_costs_its_execution_time_and_its_blobs_share_it(self):
        self.put("ac", 1, result(10.0, outputs=[key(0x10), key(0x11)], stdout=key(0x12)))
        for n in (0x10, 0x11, 0x12):
            self.put("cas", n, b"x")
        prices = self.prices()
        self.assertAlmostEqual(prices[f"disk/ac/{key(1)[:2]}/{key(1)}"], 10.0)
        for n in (0x10, 0x11, 0x12):
            self.assertAlmostEqual(prices[f"disk/cas/{key(n)[:2]}/{key(n)}"], 10.0 / 3)

    def test_the_files_of_an_output_tree_belong_to_the_result(self):
        self.put("ac", 2, result(8.0, trees=[key(0x20)]))
        self.put("cas", 0x20, tree(key(0x21), key(0x22)))
        self.put("cas", 0x21, b"a")
        self.put("cas", 0x22, b"b")
        prices = self.prices()
        self.assertAlmostEqual(prices[f"disk/cas/{key(0x21)[:2]}/{key(0x21)}"], 8.0 / 3)
        self.assertAlmostEqual(prices[f"disk/cas/{key(0x22)[:2]}/{key(0x22)}"], 8.0 / 3)

    def test_a_blob_shared_by_two_results_pays_for_both(self):
        self.put("ac", 3, result(4.0, outputs=[key(0x30)]))
        self.put("ac", 4, result(6.0, outputs=[key(0x30)]))
        self.put("cas", 0x30, b"x")
        self.assertAlmostEqual(self.prices()[f"disk/cas/{key(0x30)[:2]}/{key(0x30)}"], 10.0)

    def test_a_blob_no_result_needs_is_free(self):
        self.put("cas", 0x40, b"x")
        self.assertEqual(self.prices()[f"disk/cas/{key(0x40)[:2]}/{key(0x40)}"], 0.0)

    def test_a_result_without_timings_costs_nothing(self):
        self.put("ac", 5, result(None, outputs=[key(0x50)]))
        self.assertEqual(self.prices()[f"disk/ac/{key(5)[:2]}/{key(5)}"], 0.0)

    def test_an_entry_that_is_not_a_result_costs_nothing(self):
        self.put("ac", 6, b"\xff\xff")
        self.put("cas", 0x60, b"x")
        prices = self.prices()
        self.assertEqual(prices[f"disk/ac/{key(6)[:2]}/{key(6)}"], 0.0)
        self.assertEqual(prices[f"disk/cas/{key(0x60)[:2]}/{key(0x60)}"], 0.0)

    def test_the_command_prints_nul_terminated_records(self):
        self.put("ac", 7, result(2.0, outputs=[key(0x70)]))
        self.put("cas", 0x70, b"x")
        done = subprocess.run(
            [sys.executable, "-I", str(Path(cost.__file__)), str(self.disk)],
            capture_output=True, check=True)
        records = done.stdout.split(b"\0")[:-1]
        self.assertEqual(sorted(r.split(b"\t")[0] for r in records), [b"2.000000", b"2.000000"])
        self.assertIn(f"disk/cas/{key(0x70)[:2]}/{key(0x70)}".encode(), done.stdout)


if __name__ == "__main__":
    unittest.main()
