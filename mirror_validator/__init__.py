# -*- coding: utf-8 -*-
"""Topic mirror failover offset validator.

A stdlib-only simulator/auditor for a Kafka-style topic mirror that replicates
a topic partition from a primary cluster to a standby (mirror) cluster.

All cluster/topic/offset/epoch/checkpoint/event state consumed by this package
is SIMULATED input data; nothing here connects to a real broker.
"""

from .engine import validate_scenario, validate_dict
from .model import Scenario, ScenarioError, load_scenario_file
from .render import render_text, render_json

__version__ = "1.0.0"
__all__ = [
    "validate_scenario",
    "validate_dict",
    "Scenario",
    "ScenarioError",
    "load_scenario_file",
    "render_text",
    "render_json",
]
