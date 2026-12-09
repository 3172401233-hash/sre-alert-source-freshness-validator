from __future__ import annotations

import unittest

from alertvalidator.model import Sample
from alertvalidator.transport import decode, encode


class TransportTests(unittest.TestCase):
    def test_roundtrip(self) -> None:
        sample = Sample("e", "o", 3, 7, 1.5, 42.0, 0.2)
        self.assertEqual(decode(encode(sample)), sample)

    def test_garbage_rejected(self) -> None:
        self.assertIsNone(decode(b"not-json"))
        self.assertIsNone(decode(b'{"m":"other"}'))


if __name__ == "__main__":
    unittest.main()
