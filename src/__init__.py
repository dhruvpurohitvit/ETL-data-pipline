"""NYC 311 pipeline modules.

Flat on purpose - no packaging, no pyproject.toml. Databricks Git folders put
the repo root on sys.path, so `from src import bronze` just works in a
notebook. Keeping it simple means there is nothing to build or install.
"""
