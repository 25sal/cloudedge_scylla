#!/usr/bin/env python3
"""Prepare compact-model scenarios and validate/plot their Scylla XES logs."""

import argparse
import csv
import html
import math
import os
import subprocess
import xml.etree.ElementTree as ET
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
OUTPUT = HERE / "scalability_results"
BPMN = "http://www.omg.org/spec/BPMN/20100524/MODEL"
BSIM = "http://bsim.hpi.uni-potsdam.de/scylla/simModel"
NS = {"bpmn": BPMN, "bsim": BSIM}
ET.register_namespace("bpmn", BPMN)
ET.register_namespace("bsim", BSIM)
COUNTS = (48, 96, 192)
ROUNDS = 10
CLIENT = "Client training"
SERVER = "Server aggregation"
END = "Federated learning completed"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def prepare(output):
    output.mkdir(parents=True, exist_ok=True)
    for count in COUNTS:
        folder = output / f"clients_{count}"
        require(not folder.exists(), f"Experiment directory already exists: {folder}")
        folder.mkdir()
        multiplier = count // 48

        model = ET.parse(HERE / "federated_learning.bpmn")
        task = model.find(".//bpmn:task[@id='client_round']", NS)
        require(task is not None, "Missing client_round")
        cardinality = task.find("bpmn:multiInstanceLoopCharacteristics/bpmn:loopCardinality", NS)
        require(cardinality is not None and cardinality.text == "48", "Unexpected base cardinality")
        cardinality.text = str(count)
        task.set("name", f"Client training ({count} parallel clients)")
        model.write(folder / "federated_learning.bpmn", encoding="utf-8", xml_declaration=True)

        config = ET.parse(HERE / "federated_learning.config.xml")
        client_task = config.find(".//bsim:task[@id='client_round']", NS)
        server_task = config.find(".//bsim:task[@id='server_round']", NS)
        require(client_task is not None and server_task is not None, "Missing compact-model tasks")
        client_task.set("name", f"Client training ({count} parallel clients)")
        for key in ("numInstructions", "rxMB"):
            attribute = server_task.find(f"bsim:attribute[@key='{key}']", NS)
            require(attribute is not None, f"Missing server {key}")
            attribute.set("value", format(float(attribute.get("value")) * multiplier, ".12g"))
        config.write(folder / "federated_learning.config.xml", encoding="utf-8", xml_declaration=True)

        glob = ET.parse(HERE / "federated_learning.global.xml")
        resource = glob.find(".//bsim:dynamicResource[@id='client']", NS)
        require(resource is not None, "Missing client resource")
        originals = resource.findall("bsim:instance", NS)
        require(len(originals) == 48, f"Expected 48 base instances, got {len(originals)}")
        resource.set("defaultQuantity", str(count))
        for cohort in range(2, multiplier + 1):
            for instance in originals:
                clone = ET.fromstring(ET.tostring(instance))
                clone.set("name", f"{instance.get('name')}_cohort{cohort}")
                resource.append(clone)
        glob.write(folder / "federated_learning.global.xml", encoding="utf-8", xml_declaration=True)
        print(f"Prepared {folder}")


def run(output):
    class_file = ROOT / "target/classes/de/hpi/bpt/scylla/Scylla.class"
    require(class_file.exists() and (ROOT / "target/libs").is_dir(), "Build Scylla before running experiments")
    prepare(output)
    classpath = os.pathsep.join((str(ROOT / "target/classes"), str(ROOT / "target/libs/*")))
    for count in COUNTS:
        folder = output / f"clients_{count}"
        command = ["java", "-Dscylla.quiet=true", "-cp", classpath, "de.hpi.bpt.scylla.Scylla",
                   "--headless", f"--config={folder / 'federated_learning.global.xml'}",
                   f"--bpmn={folder / 'federated_learning.bpmn'}",
                   f"--sim={folder / 'federated_learning.config.xml'}", "--enable-bps-logging"]
        print(f"Running {count} clients...", flush=True)
        with (folder / "simulation.log").open("w", encoding="utf-8") as log:
            subprocess.run(command, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT, check=True)
    analyze(output)


def read_events(path):
    root = ET.parse(path).getroot()
    traces = root.findall("trace")
    require(len(traces) == 1, f"{path}: expected one process trace, found {len(traces)}")
    for element in traces[0].findall("event"):
        values = {child.get("key"): child.get("value") for child in element}
        name, phase, timestamp = (values.get(key) for key in
                                   ("concept:name", "lifecycle:transition", "time:timestamp"))
        require(name is not None and phase is not None and timestamp is not None, f"{path}: invalid event")
        yield {
            "name": name, "phase": phase,
            "time": datetime.fromisoformat(timestamp.replace("Z", "+00:00")).timestamp(),
            "resource": values.get("org:resource"),
            "index": values.get("scylla:multiInstanceIndex"),
        }


def summarize(folder, count):
    logs = list(folder.glob("output_*/federated_learning.xes"))
    require(len(logs) == 1, f"{folder}: expected one XES log, found {len(logs)}")
    resource_xml = ET.parse(folder / "federated_learning.global.xml")
    instances = resource_xml.findall(".//bsim:dynamicResource[@id='client']/bsim:instance", NS)
    profiles = {f"client_{item.get('name')}": item.get("model") for item in instances}
    require(len(profiles) == count and all(profiles.values()), "Invalid client instance definitions")
    completed, assignments, client_rows, round_rows = 0, {}, [], []
    current, previous_server_end, application_start, first_round_start, final_count = None, None, None, None, 0
    counts = Counter()
    for event in read_events(logs[0]):
        name, phase, time = event["name"], event["phase"], event["time"]
        if name == "Round_Start" and phase == "start" and first_round_start is None:
            first_round_start = time
        elif name.startswith(CLIENT):
            require(phase in ("start", "complete"), f"Unexpected client transition {phase}")
            counts[f"client_{phase}"] += 1
            require(event["index"] is not None and event["index"].isdigit(), "Missing multi-instance index")
            index = int(event["index"])
            resource = event["resource"]
            require(0 <= index < count and resource in profiles, f"Invalid client {index}: {resource}")
            if phase == "start":
                if current is None:
                    require(previous_server_end is None or time >= previous_server_end, "Round began before server finished")
                    if application_start is None:
                        application_start = time
                    current = {"start": time, "starts": {}, "ends": {}, "server_start": None}
                require(current["server_start"] is None and index not in current["starts"], "Duplicate or late client start")
                require(index not in assignments or assignments[index] == resource, f"Affinity changed for index {index}")
                assignments[index] = resource
                current["starts"][index] = event
            else:
                require(current is not None and current["server_start"] is None, "Unexpected client completion")
                start = current["starts"].get(index)
                require(start is not None and index not in current["ends"], "Duplicate or unmatched completion")
                require(start["resource"] == resource and time >= start["time"], "Invalid client completion")
                current["ends"][index] = event
        elif name == SERVER:
            require(phase in ("start", "complete") and current is not None, "Unexpected server event")
            counts[f"server_{phase}"] += 1
            if phase == "start":
                require(current["server_start"] is None, "Duplicate server start")
                require(len(current["starts"]) == count and len(current["ends"]) == count,
                        "Server started before all clients completed")
                require(len({e["resource"] for e in current["starts"].values()}) == count,
                        "Client resources are not unique")
                require(all(e["time"] <= time for e in current["ends"].values()), "Barrier ordering violation")
                current["server_start"] = time
            else:
                server_start = current["server_start"]
                require(server_start is not None and time >= server_start, "Unmatched server completion")
                completed += 1
                observed_start = previous_server_end if previous_server_end is not None else first_round_start
                require(observed_start is not None and observed_start <= current["start"],
                        "Missing or invalid first round start")
                durations = []
                idles = []
                for index, start in current["starts"].items():
                    finish = current["ends"][index]
                    duration, idle = finish["time"] - start["time"], server_start - finish["time"]
                    durations.append(duration)
                    idles.append(idle)
                    client_rows.append({"clients": count, "round": completed, "index": index,
                                        "resource": start["resource"], "profile": profiles[start["resource"]],
                                        "duration_s": duration, "barrier_idle_s": idle})
                round_rows.append({"clients": count, "round": completed,
                                   "client_phase_s": server_start - current["start"],
                                   "server_duration_s": time - server_start,
                                   "server_observed_round_s": time - observed_start,
                                   "round_duration_s": time - current["start"],
                                   "mean_client_barrier_idle_s": sum(idles) / count,
                                   "total_client_barrier_idle_s": sum(idles)})
                previous_server_end, current = time, None
        elif name == END and phase == "complete":
            require(current is None and completed == ROUNDS, "Process ended before all rounds completed")
            final_count += 1

    expected = {"client_start": count * ROUNDS, "client_complete": count * ROUNDS,
                "server_start": ROUNDS, "server_complete": ROUNDS}
    require(dict(counts) == expected and completed == ROUNDS and final_count == 1,
            f"{folder}: incomplete simulation: {dict(counts)}, rounds={completed}, endings={final_count}")
    require(len(assignments) == count and len(set(assignments.values())) == count, "Incomplete affinity mapping")
    require(application_start is not None and previous_server_end is not None, "Missing application timing")
    total = previous_server_end - application_start
    summary = {"clients": count, "rounds": completed, "application_duration_s": total,
               "mean_round_duration_s": sum(row["round_duration_s"] for row in round_rows) / completed,
               "mean_server_duration_s": sum(r["server_duration_s"] for r in round_rows) / completed,
               "mean_barrier_idle_per_client_s": sum(r["barrier_idle_s"] for r in client_rows) / len(client_rows),
               "total_client_barrier_idle_s": sum(r["barrier_idle_s"] for r in client_rows),
               "client_updates_per_simulated_second": count * completed / total}
    return summary, round_rows, client_rows


def write_csv(path, rows):
    require(bool(rows), f"No data for {path}")
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)


def chart(path, title, labels, series, ylabel):
    width, height = 1000, 520
    left, top, plot_w, plot_h = 90, 75, 710, 340
    maximum = max(value for _, values in series for value in values)
    ymax = max(1, math.ceil(maximum * 1.15 / 100) * 100)
    colors = ("#2563eb", "#dc2626", "#059669", "#9333ea", "#d97706", "#0891b2")
    esc = lambda value: html.escape(str(value), quote=True)
    parts = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}">',
             '<rect width="100%" height="100%" fill="white"/>',
             f'<text x="500" y="34" text-anchor="middle" font-family="sans-serif" font-size="20" font-weight="bold">{esc(title)}</text>',
             f'<text x="22" y="245" transform="rotate(-90 22 245)" text-anchor="middle" font-family="sans-serif" font-size="13">{esc(ylabel)}</text>']
    for tick in range(6):
        y = top + plot_h * (1 - tick / 5)
        parts.extend([f'<line x1="{left}" y1="{y:.1f}" x2="{left + plot_w}" y2="{y:.1f}" stroke="#e5e7eb"/>',
                      f'<text x="{left-10}" y="{y+4:.1f}" text-anchor="end" font-family="sans-serif" font-size="11">{ymax*tick/5:.0f}</text>'])
    slot = plot_w / len(labels)
    bar = slot / (len(series) + 1)
    for i, label in enumerate(labels):
        center = left + slot * (i + 0.5)
        y_label = top + plot_h + 23
        if len(str(label)) > 12:
            parts.append(f'<text x="{center:.1f}" y="{y_label}" transform="rotate(-25 {center:.1f} {y_label})" text-anchor="end" font-family="sans-serif" font-size="10">{esc(label)}</text>')
        else:
            parts.append(f'<text x="{center:.1f}" y="{y_label}" text-anchor="middle" font-family="sans-serif" font-size="10">{esc(label)}</text>')
        for j, (_, values) in enumerate(series):
            value = values[i]
            x = center - len(series)*bar/2 + j*bar
            h = value / ymax * plot_h
            parts.append(f'<rect x="{x:.1f}" y="{top+plot_h-h:.1f}" width="{bar*0.8:.1f}" height="{h:.1f}" fill="{colors[j % len(colors)]}"/>')
            if len(labels) <= 6:
                parts.append(f'<text x="{x+bar*0.4:.1f}" y="{top+plot_h-h-5:.1f}" text-anchor="middle" font-family="sans-serif" font-size="10">{value:.0f}</text>')
    for j, (name, _) in enumerate(series):
        y = top + j*24
        parts.extend([f'<rect x="825" y="{y-9}" width="12" height="12" fill="{colors[j % len(colors)]}"/>',
                      f'<text x="843" y="{y+2}" font-family="sans-serif" font-size="11">{esc(name)}</text>'])
    parts.append("</svg>")
    path.write_text("\n".join(parts), encoding="utf-8")


def analyze(output):
    summaries, rounds, clients = [], [], []
    for count in COUNTS:
        summary, per_round, per_client = summarize(output / f"clients_{count}", count)
        summaries.append(summary)
        rounds.extend(per_round)
        clients.extend(per_client)
    write_csv(output / "scalability.csv", summaries)
    write_csv(output / "rounds.csv", rounds)
    write_csv(output / "client_rounds.csv", clients)
    labels = [str(n) for n in range(1, ROUNDS + 1)]
    for filename, title, key in (
        ("round_duration.svg", "Durata del round (client e server)", "round_duration_s"),
        ("server_duration.svg", "Durata aggregazione server", "server_duration_s"),
        ("server_observed_round.svg", "Durata round osservata dal server", "server_observed_round_s"),
        ("barrier_idle.svg", "Attesa media client alla barriera", "mean_client_barrier_idle_s"),
    ):
        series = [(f"{count} client", [r[key] for r in rounds if r["clients"] == count]) for count in COUNTS]
        chart(output / filename, title, labels, series, "Secondi simulati")
    profiles = defaultdict(list)
    for row in clients:
        if row["clients"] == 48:
            profiles[row["profile"]].append(row["duration_s"])
    names = sorted(profiles)
    chart(output / "heterogeneous_clients.svg", "Durata media training per profilo (48 client)", names,
          [("Training", [sum(profiles[n]) / len(profiles[n]) for n in names])], "Secondi simulati")
    profile_idle = defaultdict(list)
    for row in clients:
        if row["clients"] == 48:
            profile_idle[row["profile"]].append(row["barrier_idle_s"])
    chart(output / "profile_idle.svg", "Attesa media alla barriera per profilo (48 client)", names,
          [("Attesa", [sum(profile_idle[n]) / len(profile_idle[n]) for n in names])], "Secondi simulati")
    chart(output / "scalability.svg", "Durata totale applicazione", [str(n) for n in COUNTS],
          [("Applicazione", [r["application_duration_s"] for r in summaries])], "Secondi simulati")
    print(f"Validated 10 rounds, barriers and stable client affinity for {COUNTS}; results: {output}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("run", "prepare", "analyze"))
    parser.add_argument("--output", type=Path, default=OUTPUT)
    args = parser.parse_args()
    if args.action == "run":
        run(args.output.resolve())
    elif args.action == "prepare":
        prepare(args.output.resolve())
    else:
        analyze(args.output.resolve())


if __name__ == "__main__":
    main()
