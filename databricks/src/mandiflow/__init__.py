"""MandiFlow transformations.

The modules here contain DataFrame-in, DataFrame-out functions with no side
effects, so they run unchanged on Databricks and in local unit tests. Reading
and writing tables is kept in ``tables.py`` and the ``run_*.py`` entry points.
"""
