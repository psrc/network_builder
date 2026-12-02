"""Pipeline steps for network_builder.

Each step takes DataFrames (plus config/logger) and returns DataFrames.
Steps are grouped by when they run:

* run_once      - once per build, before the per-period loop
* period        - once per time period
* once_from_am  - once, from the AM period's network
* outputs       - writing tables to disk
"""
