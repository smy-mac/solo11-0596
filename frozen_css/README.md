# frozen_css — frozen v1 row-group writer/reader snapshot

This package is a verbatim snapshot of `columnar_scan_store` at git commit
`797d684` ("Verified Workbench V2 baseline"). It exists so the offline
regression (`tools/verify_telemetry.py`, `tests/test_telemetry_upgrade.py`)
can run the required A/B protocol:

- every round writes its **first batch** with this frozen v1 implementation
  into a fresh table directory;
- the frozen control keeps writing all 24 batches with this package;
- the upgraded build (`columnar_scan_store`) appends batches 2..24 directly
  onto the frozen batch-1 table, leaving the existing group bytes untouched.

Do not modify this package. The upgraded reader is a strict superset that
still decodes every v1 page encoding produced here.
