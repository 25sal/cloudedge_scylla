"""Regression tests for the compact-model experiment log validator."""

import tempfile
import unittest
import xml.etree.ElementTree as ET
from pathlib import Path
from unittest.mock import patch

import run_scalability as scaling


class LogValidationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.folder = Path(self.temp.name)
        (self.folder / "output_test").mkdir()
        global_root = ET.Element(f"{{{scaling.BSIM}}}globalConfiguration")
        resource = ET.SubElement(global_root, f"{{{scaling.BSIM}}}dynamicResource", id="client")
        for index in range(2):
            ET.SubElement(resource, f"{{{scaling.BSIM}}}instance", name=f"r{index}", model=f"p{index}")
        ET.ElementTree(global_root).write(self.folder / "federated_learning.global.xml")
        self.events = []

    def event(self, name, phase, second, index=None, resource=None):
        values = {"concept:name": name, "lifecycle:transition": phase,
                  "time:timestamp": f"2025-01-01T00:00:{second:02d}+00:00"}
        if index is not None:
            values["scylla:multiInstanceIndex"] = str(index)
        if resource is not None:
            values["org:resource"] = resource
        self.events.append(values)

    def write(self):
        log = ET.Element("log")
        trace = ET.SubElement(log, "trace")
        for values in self.events:
            event = ET.SubElement(trace, "event")
            for key, value in values.items():
                ET.SubElement(event, "string", key=key, value=value)
        ET.ElementTree(log).write(self.folder / "output_test" / "federated_learning.xes")

    def round(self, start, swapped=False):
        resources = ["client_r1", "client_r0"] if swapped else ["client_r0", "client_r1"]
        self.event("Round_Start", "start", start)
        for index in range(2):
            self.event(scaling.CLIENT, "start", start, index, resources[index])
        for index in range(2):
            self.event(scaling.CLIENT, "complete", start + index + 1, index, resources[index])
        self.event(scaling.SERVER, "start", start + 2)
        self.event(scaling.SERVER, "complete", start + 3)

    @patch.object(scaling, "ROUNDS", 2)
    def test_valid_log_measures_elapsed_time_including_between_round_gap(self):
        self.round(0)
        self.round(5)
        self.event(scaling.END, "complete", 8)
        self.write()
        summary, rounds, clients = scaling.summarize(self.folder, 2)
        self.assertEqual(summary["application_duration_s"], 8)
        self.assertEqual(summary["mean_round_duration_s"], 3)
        self.assertEqual(len(rounds), 2)
        self.assertEqual(len(clients), 4)

    @patch.object(scaling, "ROUNDS", 2)
    def test_rejects_changed_affinity(self):
        self.round(0)
        self.round(5, swapped=True)
        self.event(scaling.END, "complete", 8)
        self.write()
        with self.assertRaisesRegex(ValueError, "Affinity changed"):
            scaling.summarize(self.folder, 2)

    @patch.object(scaling, "ROUNDS", 2)
    def test_rejects_server_before_barrier(self):
        self.round(0)
        self.events[4], self.events[5] = self.events[5], self.events[4]
        self.write()
        with self.assertRaisesRegex(ValueError, "before all clients"):
            scaling.summarize(self.folder, 2)


if __name__ == "__main__":
    unittest.main()
