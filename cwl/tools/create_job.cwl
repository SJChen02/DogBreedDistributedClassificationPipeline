#!/usr/bin/env cwl-runner
# Mint a new workflow_runs row and capture the assigned job_id.
#
# The shell wrapper invokes create_job.py, whose stdout is the bare integer
# job_id. We capture that stdout as a File (job_id.txt) so downstream steps
# can consume it without InlineJavascriptRequirement (see 06-cwl.yml — we
# deliberately keep JS out of our CWL stack to minimise install surface).
cwlVersion: v1.2
class: CommandLineTool

baseCommand: [/opt/eda2cw/scripts/cwl_wrappers/create_job.sh]

inputs:
  dataset_name:
    type: string
    doc: "workflow_runs.dataset_name (e.g. 'dogs-world')."
    inputBinding:
      prefix: --dataset
  model_name:
    type: string
    doc: "workflow_runs.model_name (e.g. 'resnet50_imagenet1k_v2')."
    inputBinding:
      prefix: --model
  dataset_url:
    type: string?
    doc: "Optional source URL recorded as workflow_runs.dataset_url."
    inputBinding:
      prefix: --dataset-url
  notes:
    type: string?
    doc: "Optional free-form operator note recorded as workflow_runs.notes."
    inputBinding:
      prefix: --notes

stdout: job_id.txt

outputs:
  job_id_file:
    type: File
    doc: "File whose sole contents is the integer job_id (consumed by all downstream steps)."
    outputBinding:
      glob: job_id.txt
