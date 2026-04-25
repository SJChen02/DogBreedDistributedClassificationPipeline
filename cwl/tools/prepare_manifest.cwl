#!/usr/bin/env cwl-runner
# Build the manifest CSV for one run.
# This step runs on worker-01, where the dataset lives, and streams the CSV back to host.
cwlVersion: v1.2
class: CommandLineTool

baseCommand: [/opt/eda2cw/scripts/cwl_wrappers/prepare_manifest.sh]

inputs:
  job_id_file:
    type: File
    doc: "job_id file from create_job."
    inputBinding:
      position: 1
  dataset_root:
    type: string
    doc: "Dataset folder path on worker-01."
    inputBinding:
      position: 2
  worker_ip:
    type: string?
    doc: "Optional worker IP override."
    inputBinding:
      position: 10
      prefix: --worker-ip
  limit:
    type: int?
    doc: |
      Optional limit on how many images to include.
      Useful for smoke tests. Leave it out for a full run.
    inputBinding:
      position: 11
      prefix: --limit

stdout: manifest.csv

outputs:
  manifest:
    type: File
    doc: "Manifest CSV with one row per image."
    outputBinding:
      glob: manifest.csv
