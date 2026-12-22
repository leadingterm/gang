from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import ci_cache_order as order

RATE = 13_000_000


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


def digest(hash_):
    return field(1, hash_.encode()) + field(2, 1)


def stamp(seconds):
    whole = int(seconds)
    return field(1, whole) + field(2, int(round((seconds - whole) * 1e9)))


def result(seconds, outputs=(), trees=(), stdout=None):
    data = b"".join(field(2, field(1, b"out") + field(2, digest(h))) for h in outputs)
    data += b"".join(field(3, field(1, b"dir") + field(3, digest(h))) for h in trees)
    if stdout:
        data += field(6, digest(stdout))
    data += field(9, field(7, stamp(1000.0)) + field(8, stamp(1000.0 + seconds)))
    return data


def tree(*files):
    root = b"".join(field(1, field(1, b"f") + field(2, digest(h))) for h in files[:1])
    children = b"".join(field(2, field(1, field(1, b"f") + field(2, digest(h)))) for h in files[1:])
    return field(1, root) + children


def key(n):
    return f"{n:064x}"


def noise(n, size):
    out = bytearray()
    state = n * 2654435761 % 2**32 or 1
    while len(out) < size:
        state = (state * 1103515245 + 12345) % 2**31
        out += state.to_bytes(4, "little")
    return bytes(out[:size])


class PlanTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="gang-order-")
        self.addCleanup(self.temp.cleanup)
        self.stage = Path(self.temp.name)

    def result(self, n, seconds, blobs, size=20000, **kwargs):
        self.write("ac", n, result(seconds, outputs=blobs, **kwargs))
        for blob in blobs:
            if not (self.stage / "disk" / "cas" / blob[:2] / blob).exists():
                self.write("cas", int(blob, 16), noise(int(blob, 16), size))

    def write(self, kind, n, data):
        path = self.stage / "disk" / kind / key(n)[:2] / key(n)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)

    def archive(self, n, size=20000):
        folder = self.stage / "repository" / "content_addressable" / "sha256" / key(n)
        folder.mkdir(parents=True, exist_ok=True)
        (folder / "file").write_bytes(noise(n, size))

    def plan(self, jobs=None):
        return order.plan(self.stage, jobs or {}, RATE)

    def names(self, step):
        return [Path(f).name for f in step[1]]

    def test_evicting_a_result_takes_its_blobs_with_it(self):
        self.result(1, 5.0, [key(0x10), key(0x11)])
        (first,) = self.plan()
        self.assertEqual(sorted(self.names(first)), sorted([key(1), key(0x10), key(0x11)]))
        self.assertGreater(first[0], 40000)

    def test_a_shared_blob_goes_with_the_last_result_that_names_it(self):
        self.result(1, 1.0, [key(0x10)])
        self.result(2, 9.0, [key(0x10)])
        first, second = self.plan()
        self.assertEqual(self.names(first), [key(1)])
        self.assertEqual(sorted(self.names(second)), sorted([key(2), key(0x10)]))

    def test_a_blob_names_its_cost_as_a_share_of_its_bytes(self):
        # Two results of equal seconds share a large blob; the one with a private blob as well is larger,
        # so it has the lower density and goes first.
        self.result(1, 4.0, [key(0x10)], size=40000)
        self.result(2, 4.0, [key(0x10), key(0x20)], size=40000)
        first, _ = self.plan()
        self.assertEqual(self.names(first)[0], key(2))

    def test_the_output_tree_of_a_result_belongs_to_it(self):
        self.write("cas", 0x30, tree(key(0x31), key(0x32)))
        self.write("cas", 0x31, noise(1, 5000))
        self.write("cas", 0x32, noise(2, 5000))
        self.write("ac", 3, result(7.0, trees=[key(0x30)]))
        (only,) = self.plan()
        self.assertEqual(sorted(self.names(only)), sorted([key(3), key(0x30), key(0x31), key(0x32)]))

    def test_dead_units_go_before_any_live_one(self):
        self.result(1, 0.5, [key(0x10)])
        self.write("cas", 0x77, noise(7, 9000))          # no result names it
        self.write("ac", 4, result(900.0, outputs=[key(0x40)]))  # its blob is missing
        steps = self.plan()
        self.assertEqual({n for s in steps[:2] for n in self.names(s)}, {key(0x77), key(4)})
        self.assertEqual(self.names(steps[2])[0], key(1))

    def test_a_result_with_an_empty_stream_is_not_dead(self):
        # Bazel does not store the empty blob, so a result naming it still hits.
        empty = order.EMPTY
        self.write("cas", 0x10, noise(1, 5000))
        self.write("ac", 6, result(3.0, outputs=[key(0x10)], stdout=empty))
        self.assertEqual(order.dangling(self.stage), [])
        (only,) = self.plan()
        self.assertEqual(sorted(self.names(only)), sorted([key(6), key(0x10)]))

    def test_an_entry_that_is_not_a_result_is_dead(self):
        self.write("ac", 5, b"\xff\xff")
        self.assertEqual(order.dangling(self.stage), [f"disk/ac/{key(5)[:2]}/{key(5)}"])

    def test_dangling_lists_a_result_naming_a_missing_blob_and_nothing_else(self):
        self.result(1, 2.0, [key(0x10)])
        self.write("ac", 2, result(2.0, outputs=[key(0x20)]))
        self.assertEqual(order.dangling(self.stage), [f"disk/ac/{key(2)[:2]}/{key(2)}"])

    def test_jobs_scale_a_result_and_an_archive_alike(self):
        # The result is worth about 12 us per byte; an archive refetches at 13 MB/s, 0.08 us per byte per job.
        self.result(1, 1.0, [key(0x10)], size=40000)
        self.archive(0x50, size=40000)
        archive = f"repository/content_addressable/sha256/{key(0x50)}/file"
        self.assertEqual(self.names(self.plan()[0]), [key(0x50)])
        self.assertEqual(self.names(self.plan({archive: 400})[0])[0], key(1))

    def test_an_archive_is_one_unit_with_its_markers(self):
        self.archive(0x50)
        folder = self.stage / "repository" / "content_addressable" / "sha256" / key(0x50)
        (folder / "id-a").write_bytes(b"m")
        (only,) = self.plan()
        self.assertEqual(only[1], [f"repository/content_addressable/sha256/{key(0x50)}"])

    def test_the_command_prints_nul_terminated_records(self):
        self.result(1, 1.0, [key(0x10)])
        done = subprocess.run([sys.executable, "-I", order.__file__, "--fetch-rate", str(RATE), str(self.stage)],
                              capture_output=True, check=True)
        (record,) = done.stdout.split(b"\0")[:-1]
        self.assertEqual(len(record.split(b"\t")), 3)

    def test_use_counts_must_be_well_formed(self):
        uses = self.stage / "uses"
        uses.write_bytes(b"no-count-here\0")
        done = subprocess.run([sys.executable, "-I", order.__file__, "--uses", str(uses),
                               "--fetch-rate", str(RATE), str(self.stage)], capture_output=True)
        self.assertEqual(done.returncode, 1)


if __name__ == "__main__":
    unittest.main()
