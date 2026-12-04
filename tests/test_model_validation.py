# -*- coding: utf-8 -*-
"""Input parsing guards for malformed scenarios."""

import copy
import unittest

from mirror_validator import validate_dict
from mirror_validator.model import ScenarioError, Scenario
from mirror_validator.engine import validate_scenario
from mirror_validator.scenarios import healthy_scenario


class ModelValidationTests(unittest.TestCase):
    def test_duplicate_target_offset_rejected(self):
        data = healthy_scenario()
        data["target"]["records"][1]["offset"] = 0
        with self.assertRaises(ScenarioError):
            validate_dict(data)

    def test_duplicate_source_offset_rejected(self):
        data = healthy_scenario()
        data["source"]["records"][2]["offset"] = 0
        with self.assertRaises(ScenarioError):
            Scenario.from_dict(data)

    def test_missing_required_end_offset_rejected(self):
        data = healthy_scenario()
        del data["source"]["end_offset"]
        with self.assertRaises(ScenarioError):
            Scenario.from_dict(data)

    def test_bad_offset_type_rejected(self):
        data = copy.deepcopy(healthy_scenario())
        data["source"]["end_offset"] = "not-an-int"
        with self.assertRaises(ScenarioError):
            Scenario.from_dict(data)

    def test_bool_is_not_accepted_as_integer(self):
        data = copy.deepcopy(healthy_scenario())
        data["source"]["end_offset"] = True
        with self.assertRaises(ScenarioError):
            Scenario.from_dict(data)

    def test_non_object_document_rejected(self):
        with self.assertRaises(ScenarioError):
            Scenario.from_dict([1, 2, 3])

    def test_validate_scenario_rejects_other_types(self):
        with self.assertRaises(ScenarioError):
            validate_scenario("not-a-scenario")


if __name__ == "__main__":
    unittest.main()
