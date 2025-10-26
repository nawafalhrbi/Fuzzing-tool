# Simple tests for core functions in pyfuzz_async.py
# Run with: pytest -q

import pytest
from pyfuzz_async import build_candidates

def test_build_candidates_with_token():
    base = "https://example.com/FUZZ"
    c = build_candidates(base, "admin", ["php", ""])
    assert "https://example.com/admin.php" in c
    assert "https://example.com/admin" in c

def test_build_candidates_with_bruteforce_append():
    base = "https://example.com/dir"
    c = build_candidates(base, "file", ["txt", ""])
    assert any("file.txt" in u for u in c)
    assert any("file" in u for u in c)
