"""Merkle tree (RFC 6962 structure): roots, audit paths, and the properties seals rely on."""

import hashlib

import pytest

from mailroom_archive.seal.merkle import EMPTY_ROOT, inclusion_proof, merkle_root, verify_inclusion


def leaves(n):
    return [hashlib.sha256(str(i).encode()).digest() for i in range(n)]


def h(b):
    return hashlib.sha256(b).digest()


def test_golden_small_trees():
    """Pins the exact construction: domain-separated leaves (0x00) and nodes (0x01), split at
    the largest power of two below n."""
    a, b, c = leaves(3)
    assert merkle_root([]) == EMPTY_ROOT == h(b"")
    assert merkle_root([a]) == h(b"\x00" + a)
    ab = h(b"\x01" + h(b"\x00" + a) + h(b"\x00" + b))
    assert merkle_root([a, b]) == ab
    assert merkle_root([a, b, c]) == h(b"\x01" + ab + h(b"\x00" + c))


def test_odd_leaf_is_not_duplicated():
    """Regression guard for the classic 'repeat the last leaf' weakness: [a,b,c] != [a,b,c,c]."""
    a, b, c = leaves(3)
    assert merkle_root([a, b, c]) != merkle_root([a, b, c, c])


def test_a_leaf_cannot_pose_as_a_node():
    a, b = leaves(2)
    node_bytes = h(b"\x00" + a) + h(b"\x00" + b)
    assert merkle_root([node_bytes]) != merkle_root([a, b])


@pytest.mark.parametrize("n", [1, 2, 3, 4, 5, 7, 8, 9, 16, 17, 33])
def test_every_audit_path_verifies(n):
    ls = leaves(n)
    root = merkle_root(ls)
    for i, leaf in enumerate(ls):
        assert verify_inclusion(leaf, i, n, inclusion_proof(ls, i), root)


@pytest.mark.parametrize("n", [2, 5, 16])
def test_audit_path_rejects_wrong_leaf_index_or_root(n):
    ls = leaves(n)
    root, proof = merkle_root(ls), inclusion_proof(ls, 1)
    assert not verify_inclusion(b"\x00" * 32, 1, n, proof, root)
    assert not verify_inclusion(ls[1], 0, n, proof, root)
    assert not verify_inclusion(ls[1], 1, n, proof, h(b"other"))
    assert not verify_inclusion(ls[1], n, n, proof, root)


def test_any_changed_or_reordered_leaf_changes_the_root():
    ls = leaves(9)
    root = merkle_root(ls)
    for i in range(9):
        bad = list(ls)
        bad[i] = h(b"tampered")
        assert merkle_root(bad) != root
    assert merkle_root(ls[1:2] + ls[0:1] + ls[2:]) != root
