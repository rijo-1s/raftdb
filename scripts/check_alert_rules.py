#!/usr/bin/env python3
"""Checks the alert rules without a Prometheus server.

  - every expression parses as real PromQL
  - alert names are unique and CamelCase
  - every rule has severity (critical|warning), a summary and a description
  - `for` values look like durations
  - {{ }} template braces are balanced

Run:  pip install promql-parser pyyaml && python scripts/check_alert_rules.py
"""
import re
import sys

import promql_parser
import yaml

PATH = "deploy/components/monitoring/prometheusrule.yaml"
DURATION = re.compile(r"^\d+(ms|s|m|h|d|w|y)$")

errors = []


def err(msg):
    errors.append(msg)


with open(PATH) as f:
    docs = [d for d in yaml.safe_load_all(f) if d]

seen = set()
count = 0
for doc in docs:
    if doc.get("kind") != "PrometheusRule":
        continue
    for group in doc["spec"]["groups"]:
        for rule in group["rules"]:
            name = rule.get("alert", "<recording rule>")
            count += 1
            if name in seen:
                err(f"{name}: duplicate alert name")
            seen.add(name)
            if not re.fullmatch(r"[A-Z][A-Za-z0-9]+", name):
                err(f"{name}: alert names should be CamelCase")
            try:
                promql_parser.parse(rule["expr"])
            except Exception as e:  # noqa: BLE001
                err(f"{name}: expression does not parse: {e}")
            if rule.get("labels", {}).get("severity") not in ("critical", "warning"):
                err(f"{name}: labels.severity must be critical or warning")
            for key in ("summary", "description"):
                text = rule.get("annotations", {}).get(key)
                if not text:
                    err(f"{name}: annotations.{key} is missing")
                elif text.count("{{") != text.count("}}"):
                    err(f"{name}: unbalanced template braces in {key}")
            if "for" in rule and not DURATION.match(str(rule["for"])):
                err(f"{name}: bad 'for' value {rule['for']!r}")

if count == 0:
    err("no rules found")
if errors:
    print("\n".join("FAIL: " + e for e in errors))
    sys.exit(1)
print(f"ok: {count} alert rules, all expressions parse")
