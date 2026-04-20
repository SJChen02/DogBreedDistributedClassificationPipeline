#!/usr/bin/env cwl-runner
# Build a per-image manifest CSV on worker-01 and stream it back to host.
#
# The shell wrapper handles the ssh hop (worker-01 is where the dataset
# lives; cwltool runs on host). Rationale for the wrapper-vs-inlined-ssh
# decision is documented in viva_design_notes §22.
#
# Input binding shape: required args are positional, optional args are
# prefixed. See viva_design_notes §25 for why this mix avoids the
# "omitted-positional shifts the next one" trap.
cwlVersion: v1.2
class: CommandLineTool

baseCommand: [/opt/eda2cw/scripts/cwl_wrappers/prepare_manifest.sh]

inputs:
  job_id_file:
    type: File
    doc: "job_id produced by create_job."
    inputBinding:
      position: 1
  dataset_root:
    type: string
    doc: "Absolute path on worker-01 (e.g. /opt/datasets/lextoumbourou_dogs-world)."
    inputBinding:
      position: 2
  worker_ip:
    type: string?
    doc: "Optional override for worker-01's IP. Defaults to 10.134.12.83."
    inputBinding:
      position: 10
      prefix: --worker-ip
  limit:
    type: int?
    doc: |
      Optional upper bound on the number of images processed — forwarded to
      prepare_manifest.py --limit N. When set, the script sorts filenames
      deterministically and takes the first N, so a smoke test with
      limit: 100 always hits the same 100 images. Omit for a full-dataset run.
    inputBinding:
      position: 11
      prefix: --limit

stdout: manifest.csv

outputs:
  manifest:
    type: File
    doc: "Per-image manifest CSV (one row per image, header + data)."
    outputBinding:
      glob: manifest.csv
