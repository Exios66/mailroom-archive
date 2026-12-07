"""Dojo runs: sealed mailroom_record runs copied into the archive behind a toggle.

``store`` needs only the Cassandra driver. ``follower`` and ``chain`` import
``mailroom_record`` (the ``dojo`` extra), so import them only when the toggle is on.
"""
