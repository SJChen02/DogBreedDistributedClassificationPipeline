#!/usr/bin/env cwl-runner
# Bulk-load the manifest CSV into Postgres job_manifest.
#
# Passes the job_id through to its own stdout so the next step (inference)
# gets an explicit File dependency on THIS step completing. That's how we
# express ordering in CWL without a dummy "marker" file: each step takes a
# job_id File in and emits a job_id File out, so the DAG edges match the
# real execution order.
cwlVersion: v1.2
class: CommandLineTool

baseCommand: [/opt/eda2cw/scripts/cwl_wrappers/import_manifest.sh]

inputs:
  job_id_file:
    type: File
    doc: "job_id produced by create_job."
    inputBinding:
      position: 1
  manifest:
    type: File
    doc: "Manifest CSV produced by prepare_manifest."
    inputBinding:
      position: 2

stdout: job_id_imported.txt

outputs:
  job_id_file_out:
    type: File
    doc: "Pass-through job_id File, gating inference on this step's success."
    outputBinding:
      glob: job_id_imported.txt
