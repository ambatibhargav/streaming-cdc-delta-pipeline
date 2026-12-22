"""Streaming CDC -> Delta Lake portfolio project.

The pure-Python core (events, dedup, merge decisions, quality checks and a
local micro-batch simulator) has no third-party dependencies, so it can be
unit-tested anywhere.  The Spark/Databricks code lives in
``streaming_cdc.spark_pipeline`` and is a cloud template: it is syntax-checked
locally but only *runs* on a Spark cluster (e.g. Databricks).
"""

from streaming_cdc.events import ChangeEvent, Operation
from streaming_cdc.merge_logic import MergeAction, decide_merge

__all__ = ["ChangeEvent", "Operation", "MergeAction", "decide_merge"]
__version__ = "0.1.0"
