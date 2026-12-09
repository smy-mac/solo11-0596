# Frozen baseline (v1 format reference)

`columnar_scan_store/` here is a byte-for-byte frozen copy of the production
package at git commit `797d684` ("Verified Workbench V2 baseline"), taken
before the streaming-memory optimization. It is the "冻结版" used by
`tools/memory_regression.py` for the A/B memory comparison and for creating
the v1 test table with the ordinary `append` path.

The optimized ("改动版") package is the top-level `/workspace/columnar_scan_store`.
Both versions read and write the same on-disk format v1.
