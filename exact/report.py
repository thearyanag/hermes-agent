"""Publish test IDs and outcomes only, leaving tracebacks off the artifact."""
import json
import os
from collections import Counter
from pathlib import Path
from xml.etree import ElementTree

base = Path(os.environ['RUNNER_TEMP'])
cases = []
for case in ElementTree.parse(base / 'report.xml').iter('testcase'):
    status = next((k for k in ['failure','error','skipped'] if case.find(k) is not None), 'passed')
    cases.append([case.get('classname'),case.get('name'),status])
assert cases, 'missing test results'
summary = dict(Counter(x[2] for x in cases))
print(json.dumps(summary))
result = dict(suite=os.environ['ARM'],counts=summary,cases=cases)
(base / 'results/tests.json').write_text(json.dumps(result), encoding='utf8')
