#!/usr/bin/env cwl-runner
# Load the manifest CSV into the database.
# It also passes the same job_id file forward so the next step can keep using it.
cwlVersion: v1.2
class: CommandLineTool

baseCommand: [/opt/eda2cw/scripts/cwl_wrappers/import_manifest.sh]

inputs:
  job_id_file:
    type: File
    doc: "job_id file from create_job."
    inputBinding:
      position: 1
  manifest:
    type: File
    doc: "Manifest CSV made by prepare_manifest."
    inputBinding:
      position: 2

stdout: job_id_imported.txt

outputs:
  job_id_file_out:
    type: File
    doc: "The same job_id file, passed on to the next step."
    outputBinding:
      glob: job_id_imported.txt
