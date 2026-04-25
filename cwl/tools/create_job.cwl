#!/usr/bin/env cwl-runner
# Create a new run record and save its job_id.
# The wrapper writes that job_id into a small file for the next steps to use.
cwlVersion: v1.2
class: CommandLineTool

baseCommand: [/opt/eda2cw/scripts/cwl_wrappers/create_job.sh]

inputs:
  dataset_name:
    type: string
    doc: "Dataset name saved for this run."
    inputBinding:
      prefix: --dataset
  model_name:
    type: string
    doc: "Model name saved for this run."
    inputBinding:
      prefix: --model
  dataset_url:
    type: string?
    doc: "Optional source URL saved for this run."
    inputBinding:
      prefix: --dataset-url
  notes:
    type: string?
    doc: "Optional note saved for this run."
    inputBinding:
      prefix: --notes

stdout: job_id.txt

outputs:
  job_id_file:
    type: File
    doc: "File containing just the job_id."
    outputBinding:
      glob: job_id.txt
