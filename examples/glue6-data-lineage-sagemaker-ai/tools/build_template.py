# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0

"""Builds template.yaml from tools/template_base.yaml and scripts/retail_job.py.
The Glue job script is embedded in the template, and a custom resource writes it to the bucket at stack creation,
so readers need only the template. Run: python3 tools/build_template.py"""
import pathlib
root = pathlib.Path(__file__).resolve().parent.parent
base = (root / 'tools' / 'template_base.yaml').read_text()
script = (root / 'scripts' / 'retail_job.py').read_text().rstrip('\n')
indent = ' ' * 8
block = '\n'.join((indent + l) if l else '' for l in script.split('\n'))
out = base.replace('__RETAIL_JOB_SCRIPT__', '|\n' + block)
code = (root / 'tools' / 'context_setup.py').read_text().rstrip('\n')
out = out.replace('__CONTEXT_SETUP_CODE__', '|\n' + '\n'.join(('          ' + l) if l else '' for l in code.split('\n')))
(root / 'template.yaml').write_text(out)
print('wrote template.yaml', len(out), 'bytes')
